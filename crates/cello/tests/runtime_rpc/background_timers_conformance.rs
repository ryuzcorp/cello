// Modified by Ryuz Corp (Cello): background-work timer/I/O/gate conformance, ported from cellDST #36, #43 (upstream #309), #59. Apache-2.0.

// A black-box runner, not node code: it boots the real `cello dev` binary
// and talks to it over a plain socket, so the execution boundary's injected
// clock/filesystem/async rules do not apply to it.
#![allow(clippy::disallowed_methods)]

//! Background work of a Durable Object or a facet, started without
//! `waitUntil()`, keeps doing what the instance's events do after the event
//! that started it ends, as on workerd:
//!
//! - its next timer fires when another request resumes it, either by
//!   aborting a sleep (whose listener clears the last timer) or by releasing
//!   a lock (denoland/celld#309);
//! - an RPC, a timer and a fetch started after a later event resumed it
//!   settle;
//! - a `storage.transaction()` it runs commits, also when a WebSocket keeps
//!   the ended event's context and when it resumes inside another event's
//!   `blockConcurrencyWhile`.
//!
//! Each leg polls its settled state with a deadline; the server guard kills
//! the child on every exit path.

use super::common;
use common::{announced, cello_command, forward_announce, NO_EXTRA_ENV};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::{Child, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

fn fixture_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/background-timers")
        .canonicalize()
        .expect("fixture exists")
}

/// A booted `cello dev` and its address. Kills the child on drop.
struct TestNode {
    child: Child,
    public: String,
    _dir: tempfile::TempDir,
}

impl TestNode {
    fn boot() -> Self {
        Self::boot_with_env(NO_EXTRA_ENV)
    }

    fn boot_with_env(
        env: impl IntoIterator<Item = (impl AsRef<std::ffi::OsStr>, impl AsRef<std::ffi::OsStr>)>,
    ) -> Self {
        let dir = tempfile::Builder::new()
            .prefix("cello-background-timers-")
            .tempdir()
            .expect("tempdir");
        let project = dir.path().join("app");
        std::fs::create_dir_all(&project).expect("create fixture dir");
        for file in ["wrangler.json", "worker.js"] {
            std::fs::copy(fixture_dir().join(file), project.join(file)).expect("copy fixture");
        }
        let mut child = cello_command(&project, env)
            .arg("dev")
            .arg(&project)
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
        std::thread::spawn(move || {
            let mut sink = Vec::new();
            let _ = stdout.read_to_end(&mut sink);
        });
        let lines: Arc<Mutex<Vec<String>>> = Arc::default();
        forward_announce(stderr, Arc::clone(&lines));
        let mut node = Self {
            child,
            public: String::new(),
            _dir: dir,
        };
        let start = Instant::now();
        loop {
            if let Some(status) = node.child.try_wait().expect("poll child") {
                panic!(
                    "cello dev exited during boot: {status}: {}",
                    lines.lock().expect("announce lock").join("\n")
                );
            }
            if let Some(public) = announced(&lines, "cello listening on ") {
                if matches!(
                    http_get(&public, "/health", Duration::from_secs(2)),
                    Ok((200, _))
                ) {
                    node.public = public;
                    return node;
                }
            }
            assert!(start.elapsed() < Duration::from_secs(120), "boot deadline");
            std::thread::sleep(Duration::from_millis(200));
        }
    }

    fn body(&self, path: &str) -> String {
        let (status, body) =
            http_get(&self.public, path, Duration::from_secs(15)).expect("cello still answers");
        assert_eq!(status, 200, "{path}: {body}");
        body
    }

    /// Poll `path` until its answer starts with `prefix`.
    fn settles_prefix(&self, path: &str, prefix: &str, deadline: Duration) {
        let end = Instant::now() + deadline;
        loop {
            let got = self.body(path);
            if got.starts_with(prefix) {
                return;
            }
            assert!(
                Instant::now() < end,
                "{path}: still {got:?}, want prefix {prefix:?}"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// Poll `path` until it answers `expected`, failing with the last answer
    /// at the deadline.
    fn settles(&self, path: &str, expected: &str, deadline: Duration) {
        let end = Instant::now() + deadline;
        loop {
            let got = self.body(path);
            if got == expected {
                return;
            }
            assert!(
                Instant::now() < end,
                "{path}: still {got:?}, want {expected:?}"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for TestNode {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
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

/// denoland/celld#309: request A starts a loop it does not await; request B
/// aborts its sleep (or releases its lock), and the loop's next timer must
/// still fire. Resume delays vary so B lands at different points of A's
/// 200 ms timer.
#[test]
fn background_timer_fires_after_another_request_resumes_it() {
    let node = TestNode::boot();
    for (start, resume) in [("/start", "/abort"), ("/wait", "/unlock")] {
        let cells = 8u64;
        for cell in 0..cells {
            let query = format!("?cell={}{cell}", &start[1..]);
            assert_eq!(node.body(&format!("{start}{query}")), "started");
            std::thread::sleep(Duration::from_millis(100 + 50 * (cell % 5)));
            assert_eq!(node.body(&format!("{resume}{query}")), "resumed");
        }
        for cell in 0..cells {
            node.settles(
                &format!("/status?cell={}{cell}", &start[1..]),
                "done",
                Duration::from_secs(5),
            );
        }
    }
}

/// Work started without waitUntil(), released by a later event after the
/// starting event ended, completes an RPC, a timer and a fetch, in an object
/// and in a facet.
#[test]
fn background_work_does_io_after_its_event_ends() {
    let node = TestNode::boot();
    for place in ["object", "facet"] {
        for (kind, expected) in [
            ("rpc", "ok pong 1"),
            ("timer", "ok timer"),
            ("fetch", "ok plain"),
        ] {
            assert_eq!(node.body(&format!("/{place}/start/{kind}")), "started");
            // The event that started the work ends before another releases it.
            std::thread::sleep(Duration::from_millis(500));
            assert_eq!(node.body(&format!("/{place}/kick/{kind}")), "kicked");
            node.settles(
                &format!("/{place}/result/{kind}"),
                expected,
                Duration::from_secs(10),
            );
        }
    }
}

/// A live instance's background work, resumed by a later event, commits a
/// `storage.transaction()`. Workerd runs every event of one instance in one
/// context, so the ended event's work behaves as the instance's events do.
fn background_transaction(arm: &str, resume: &str) {
    let node = TestNode::boot();
    for place in ["object", "facet"] {
        assert_eq!(node.body(&format!("/{place}/{arm}/x")), "armed");
        // Long enough for the arming event to end.
        std::thread::sleep(Duration::from_millis(200));
        assert_eq!(node.body(&format!("/{place}/{resume}/x")), "resumed");
        node.settles(
            &format!("/{place}/committedState/x"),
            "committed",
            Duration::from_secs(5),
        );
    }
}

#[test]
fn background_transaction_commits_when_a_later_event_resumes_it() {
    background_transaction("armPlain", "resumeTransaction");
}

/// A WebSocket the ended event opened keeps its context, and taking no more
/// claims does not hold the work back either.
#[test]
fn background_transaction_commits_while_a_socket_keeps_the_ended_context() {
    background_transaction("armTransactionWithSocket", "resumeTransaction");
}

/// The work resumes inside another event's `blockConcurrencyWhile`, so its
/// transaction rides that block (a nested block asks the same rule).
#[test]
fn background_transaction_commits_inside_another_events_block() {
    background_transaction("armPlain", "resumeInsideBlock");
}

/// The transaction fetches, then awaits a timer the arming event created
/// before the transaction: the timer belongs to that event, whose driver must
/// keep running while the later event's turn drives the transaction.
#[test]
fn background_transaction_awaits_the_ended_events_timer_inside_its_fetch() {
    background_transaction("armTransactionWithUrl", "resumeTransaction");
}

/// The arming event keeps the work with `waitUntil`, so it is idle (answered,
/// background outstanding) while a later event resumes it.
#[test]
fn background_transaction_commits_for_work_an_idle_event_kept() {
    background_transaction("armKeptTransaction", "resumeTransaction");
}

/// A stale continuation of one cell's event, resumed by a *different* cell's
/// event, must not act for the first cell: adoption and the gate answer only
/// for the driver's own live cell, so a facet's work never borrows its root's
/// turn (or another cell's) for an outbound call.
#[test]
fn stale_continuation_resumed_by_another_cell_is_refused() {
    let node = TestNode::boot();
    assert_eq!(node.body("/facet/armForeign/x"), "armed");
    // The facet's event ends; its work waits for a later event.
    std::thread::sleep(Duration::from_millis(300));
    // The root's own event resumes it: another cell's turn.
    assert_eq!(node.body("/parent/resumeForeignHere/x"), "resumed");
    // A plain module field needs no host op, so any event of the isolate can
    // read the outcome.
    node.settles(
        "/facet/foreignState/x",
        "refused: the event that issued this operation already ended",
        Duration::from_secs(5),
    );
    // The gate path is refused too, by the scope check: a foreign turn may
    // not drive this cell's transaction, and never gets as far as the gate
    // rule for its own cell.
    node.settles_prefix(
        "/facet/foreignGateState/x",
        "refused: scope ",
        Duration::from_secs(5),
    );
}

/// The same socket-retained context, resumed inside another event's
/// `blockConcurrencyWhile`: a context that takes no more claims rides the
/// block only through the same live cell's rule.
#[test]
fn background_transaction_commits_inside_a_block_with_a_socket_retained() {
    background_transaction("armTransactionWithSocket", "resumeInsideBlock");
}
