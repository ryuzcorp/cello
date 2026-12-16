// Shared-timer client-disconnect conformance (ryuzcorp/cello#322,
// upstream denoland/celld#294). Apache-2.0.

// A black-box runner, not node code: it boots the real `cello dev` binary,
// replays HTTP over raw TCP, and polls observable state with wall-clock
// deadlines, so the execution boundary's injected clock/filesystem/async
// rules do not apply to it.

//! A pending timer shared by two requests must hold its deadline when one
//! request's client hangs up.
//!
//! Workerd semantics (pinned in
//! scripts/workerd-diff/transcripts/disconnect, timer case, flag off and
//! on, against workerd 1.20261121.1): a bare sleep holds its deadline —
//! the disconnect lands mid-sleep, the sleep still resolves at its
//! deadline, and the handler runs to its end with the response discarded.
//!
//! The fixture's `/start` (request A) creates a 500 ms timer promise and
//! awaits it; `/join` (request B) arrives just after A disconnects and
//! awaits the same promise. The harness disconnects A about 50 ms in and
//! requires B to observe the full ~500 ms deadline — never an early
//! resolution — and A's handler to have run on and seen the deadline too.
//! The old reject-on-disconnect failed this with the shared promise
//! resolving at the disconnect instead of at its deadline.

#![allow(clippy::disallowed_methods)]

use super::common;
use common::{announced, cello_command, forward_announce};
use serde_json::Value;
use std::io::{Read, Write};
use std::net::{Shutdown, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

fn fixture_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/timer-shared")
        .canonicalize()
        .expect("fixture exists")
}

fn copy_dir(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).expect("copy fixture dir");
    for entry in std::fs::read_dir(src).expect("read fixture dir") {
        let entry = entry.expect("fixture entry");
        let to = dst.join(entry.file_name());
        if entry.file_type().expect("file type").is_dir() {
            copy_dir(&entry.path(), &to);
        } else {
            std::fs::copy(entry.path(), &to).expect("copy fixture file");
        }
    }
}

/// A booted `cello dev` and its address. Kills the child on drop, so a
/// failing assertion cannot leak a server onto its ports.
struct TestNode {
    child: Child,
    public: String,
}

impl TestNode {
    fn boot(project: &Path) -> Self {
        // No extra environment and no `--clean`: the fixture copies into a
        // fresh tempdir every run, so there is nothing to clean, and this
        // keeps the file runnable against older trees (notably v0.3.2,
        // where this regression must fail).
        let mut child = cello_command(project, common::NO_EXTRA_ENV)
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
        node.public = poll_until("timer-shared boot", Duration::from_secs(180), || {
            if let Some(status) = node.child.try_wait().expect("poll child") {
                panic!(
                    "cello dev exited during boot: {status}: {}",
                    announced_lines.lock().expect("announce lock").join("\n")
                );
            }
            let public = announced(&announced_lines, "cello listening on ")?;
            probe(&public).then_some(public)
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
    let start = Instant::now();
    loop {
        if let Some(value) = condition() {
            return value;
        }
        if start.elapsed() > deadline {
            panic!("{name} never became true within {deadline:?}");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// One complete HTTP/1.1 exchange, for the fixture's JSON routes.
fn get(addr: &str, path: &str) -> Result<(u16, String), String> {
    let mut stream = TcpStream::connect(addr).map_err(|error| format!("connect: {error}"))?;
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .map_err(|error| format!("timeout: {error}"))?;
    let wire =
        format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nAccept: */*\r\n\r\n");
    stream
        .write_all(wire.as_bytes())
        .map_err(|error| format!("write: {error}"))?;
    let mut raw = String::new();
    stream
        .read_to_string(&mut raw)
        .map_err(|error| format!("read: {error}"))?;
    parse_response(&raw)
}

fn parse_response(raw: &str) -> Result<(u16, String), String> {
    let (head, body) = raw
        .split_once("\r\n\r\n")
        .ok_or_else(|| format!("no head/body split in {raw:?}"))?;
    let status: u16 = head
        .lines()
        .next()
        .ok_or_else(|| format!("empty head in {raw:?}"))?
        .split_whitespace()
        .nth(1)
        .ok_or_else(|| format!("no status in {head:?}"))?
        .parse()
        .map_err(|error| format!("bad status: {error}"))?;
    Ok((status, body.to_string()))
}

fn get_json(addr: &str, path: &str) -> Value {
    let (status, body) = get(addr, path).unwrap_or_else(|error| panic!("GET {path}: {error}"));
    assert_eq!(status, 200, "GET {path} status");
    serde_json::from_str(&body).unwrap_or_else(|error| panic!("GET {path} json: {error}: {body:?}"))
}

fn probe(addr: &str) -> bool {
    get(addr, "/reset").is_ok()
}

/// The timer the disconnect raced must still resolve at its deadline for
/// both waiters: request B, which arrives just after A hangs up, and
/// request A's own handler, which runs on past the disconnect.
#[test]
fn shared_timer_holds_its_deadline_past_disconnect() {
    let dir = tempfile::Builder::new()
        .prefix("timer-shared")
        .tempdir()
        .expect("fixture tempdir");
    let project = dir.path().join("timer-shared");
    copy_dir(&fixture_dir(), &project);
    let node = TestNode::boot(&project);

    get_json(&node.public, "/reset");

    // Hold A open on a raw socket: the test, not the kernel, decides
    // exactly when the client goes away.
    let mut run = TcpStream::connect(&node.public).expect("connect /start");
    run.set_read_timeout(Some(Duration::from_secs(30)))
        .expect("run read timeout");
    run.write_all(
        format!(
            "GET /start HTTP/1.1\r\nHost: {}\r\nConnection: close\r\nAccept: */*\r\n\r\n",
            node.public
        )
        .as_bytes(),
    )
    .expect("write /start");
    let t0_ms = poll_until("shared timer created", Duration::from_secs(60), || {
        let state = get_json(&node.public, "/state");
        if state["started"].as_bool() != Some(true) {
            return None;
        }
        state["t0"].as_u64().map(|t0| t0.to_string())
    })
    .parse::<u64>()
    .expect("t0 parses");
    let at = |ms_after_t0: u64| {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("wall clock")
            .as_millis() as u64;
        let target = t0_ms.saturating_add(ms_after_t0);
        if target > now_ms {
            std::thread::sleep(Duration::from_millis(target - now_ms));
        }
    };

    // A goes away about 50 ms into the 500 ms sleep: the disconnect
    // provably lands mid-timer.
    at(50);
    run.shutdown(Shutdown::Both)
        .expect("shut down /start socket");
    drop(run);

    // B arrives just after and awaits the same promise.
    at(53);
    let joined = get_json(&node.public, "/join");
    let b_elapsed = joined["elapsed"]
        .as_u64()
        .expect("join reports its elapsed");
    assert!(
        (450..=30_000).contains(&b_elapsed),
        "B must observe the ~500 ms deadline, never an early resolution: {b_elapsed}"
    );

    // A's handler ran on past the disconnect and saw the deadline too.
    let a_elapsed = poll_until(
        "A runs on past the disconnect",
        Duration::from_secs(30),
        || {
            let state = get_json(&node.public, "/state");
            state["aElapsed"]
                .as_u64()
                .map(|elapsed| elapsed.to_string())
        },
    )
    .parse::<u64>()
    .expect("aElapsed parses");
    assert!(
        (450..=30_000).contains(&a_elapsed),
        "A must run on and observe the ~500 ms deadline after its disconnect: {a_elapsed}"
    );
}
