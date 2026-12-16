// Long-lived SSE client-disconnect conformance (Outer SSE guide shape). Apache-2.0.

// A black-box runner, not node code: it boots the real `cello dev` binary,
// replays HTTP over raw TCP, and polls observable state with wall-clock
// deadlines, so the execution boundary's injected clock/filesystem/async
// rules do not apply to it.
#![allow(clippy::disallowed_methods)]

//! A client that hangs up a streaming response must not fail or end the
//! stream with an error: the tail write parks, exactly as on workerd.
//!
//! The fixture's `/run-long` streams one chunk per second for up to 60 s
//! (the Void `eventStream` shape Outer apps use: a `TransformStream` whose
//! write failures end the stream). The harness reads the first chunk, then
//! destroys the client socket, and observes for 20 s. The workerd
//! transcript in scripts/workerd-diff/transcripts/disconnect (long cases,
//! `observed-long.json`) pins the reference: the first post-disconnect
//! write still resolves, the next pends indefinitely (no error, no close
//! within 75 s), `writer.closed` rejects ~1 s after the disconnect (~2 s into the handler), the
//! signal fires only with the flag on, and the handler never ends. The
//! fixture declares compatibility date 2026-09-01, like the guide, so
//! `request.signal` stays silent (upstream `enable_request_signal` is
//! default-on only for dates >= 2026-11-17).
//!
//! This test pins Cello to the same contract: ticks flow before the
//! disconnect, then no write ever rejects, no signal fires, and neither
//! the stream nor the handler ends within the window. (Cello parks on the
//! first post-disconnect write where workerd resolves one more before
//! parking; neither errors, ends, or fires the signal.) Here the handler
//! already returned, so it is the stream that is parked, bounded by the
//! HTTP stream idle deadline (`CELLO_HTTP_STREAM_IDLE_S`, default 60 s):
//! a handler still awaiting its response is bounded by the handler budget
//! (`CELLO_HANDLER_BUDGET_S`) instead, as workerd's own limits bound its
//! parked event either way.

use super::common;
use common::{announced, cello_command, forward_announce};
use serde_json::Value;
use std::io::{Read, Write};
use std::net::{Shutdown, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// How long the harness watches the disconnected stream stay parked
/// without erroring. Workerd shows no error, close, or end within 75 s;
/// 20 s pins the same contract on Cello without stalling the suite.
const PARK_OBSERVE_WINDOW: Duration = Duration::from_secs(20);

fn fixture_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/stream-disconnect")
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
        let mut child = cello_command(project, [("CELLO_MAX_STATELESS_ISOLATES", "1")])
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
        node.public = poll_until("stream-disconnect boot", Duration::from_secs(180), || {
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
        std::thread::sleep(Duration::from_millis(200));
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
    get(addr, "/setup").is_ok()
}

fn run_state(addr: &str) -> Value {
    get_json(addr, "/state")
}

#[test]
fn disconnected_stream_parks_without_error_matching_workerd() {
    let fixture = fixture_dir();
    let dir = tempfile::Builder::new()
        .prefix("stream-disconnect")
        .tempdir()
        .expect("fixture tempdir");
    let project = dir.path().join("stream-disconnect");
    copy_dir(&fixture, &project);
    let node = TestNode::boot(&project);

    get_json(&node.public, "/setup");

    // Hold the stream open and read the first chunk like a live client,
    // then go away mid-stream by shutting the socket down — the closest a
    // harness gets to a browser going away.
    let mut run = TcpStream::connect(&node.public).expect("connect /run-long");
    run.set_read_timeout(Some(Duration::from_secs(30)))
        .expect("run read timeout");
    run.write_all(
        format!(
            "GET /run-long HTTP/1.1\r\nHost: {}\r\nConnection: close\r\nAccept: text/event-stream\r\n\r\n",
            node.public
        )
        .as_bytes(),
    )
    .expect("write /run-long");
    let mut seen = Vec::new();
    let mut chunk = [0u8; 512];
    let start = Instant::now();
    loop {
        let n = run.read(&mut chunk).expect("read first chunk");
        assert!(n > 0, "stream ended before the first chunk");
        seen.extend_from_slice(&chunk[..n]);
        if seen.windows(5).any(|w| w == b"tick0") {
            break;
        }
        if start.elapsed() > Duration::from_secs(30) {
            panic!("first chunk never arrived: {seen:?}");
        }
    }
    run.shutdown(Shutdown::Both)
        .expect("shut down /run-long socket");
    drop(run);

    // The stream must park without error, exactly as on workerd: ticks
    // flowed before the disconnect, then nothing rejects, no signal fires
    // (2026-09-01 predates enable_request_signal), and neither the stream
    // nor the handler ends within the window. The handler already
    // returned, so the parked stream is bounded by the HTTP stream idle
    // deadline (`CELLO_HTTP_STREAM_IDLE_S`, default 60 s); a handler still
    // awaiting its response would be bounded by the handler budget
    // (`CELLO_HANDLER_BUDGET_S`) instead.
    let disconnect_at = Instant::now();
    poll_until("first tick lands", Duration::from_secs(30), || {
        let state = run_state(&node.public);
        let ticks = state["ticks"].as_array().expect("ticks log");
        (!ticks.is_empty()).then(|| state.to_string())
    });
    std::thread::sleep(PARK_OBSERVE_WINDOW);
    let state = run_state(&node.public);
    let ticks = state["ticks"].as_array().expect("ticks log");
    assert!(!ticks.is_empty(), "ticks must flow before the disconnect");
    // Only the documented extra write may complete after the disconnect:
    // workerd resolves the first post-disconnect write and then parks
    // (observed-long: writes [ok, ok], writerClosed rejected, never done).
    // A stream that keeps writing successfully past this is not parked.
    assert!(
        ticks.len() <= 2,
        "at most one post-disconnect write may complete, then the stream parks: {state}"
    );
    for tick in ticks {
        let outcome = tick[1].as_str().unwrap_or("");
        assert!(
            outcome == "ok",
            "no post-disconnect write may reject, matching workerd's silent park: {state}"
        );
    }
    assert!(
        state["signal"].is_null(),
        "no signal at compatibility date 2026-09-01: {state}"
    );
    assert!(
        state["done"].as_bool() != Some(true),
        "the handler stays parked past the disconnect, as on workerd: {state}"
    );
    assert!(
        disconnect_at.elapsed() >= PARK_OBSERVE_WINDOW,
        "observed a full window past the disconnect"
    );
}
