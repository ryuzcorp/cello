// Copyright 2026 Deno Land Inc. Apache-2.0 license.
//
// Modified by Ryuz Corp (Cello): CPU limit on deployment isolates (#330).

// A black-box runner, not node code: it boots the binary, copies a fixture,
// and polls TCP with wall-clock deadlines.
#![allow(clippy::disallowed_methods)]

//! #330: a synchronous infinite loop in a deployment handler was never
//! terminated. Deployment isolates ran with `resource_limits: None`, so the
//! CPU watchdog never armed and the wall budget could not fire without a V8
//! yield; the spin wedged the shared isolate (up to 32 cells) until restart.
//!
//! Ground truth: local workerd 1.20261121.1 does not enforce CPU time at all
//! (a `/spin` fetch hangs past any client timeout, and its own source says
//! so: "workerd's local server doesn't enforce CPU time" in
//! `src/workerd/io/limit-enforcer.h`). Production behavior comes from the
//! Cloudflare docs (Workers limits: 30 s of CPU per invocation by default,
//! `limits.cpu_ms` up to 300000; exceeding answers Error 1102 "Worker exceeded
//! resource limits"; waiting on network does not count) and the workerd
//! source at the pinned tag (`runAlarm`: alarms get a 15-minute wall budget
//! and a CPU-exceeded alarm retries with its outcome recorded).
//!
//! The fix enables the existing watchdog for deployment isolates with the
//! workerd default, honoring wrangler `limits.cpu_ms`: terminate execution,
//! fail that event with the watchdog's error, and recover the isolate so the
//! other cells on it keep serving. A Durable Object is not reset: workerd
//! only raises the chance of an eviction-and-reset past 30 s of compute, so
//! failing the event without resetting is inside its observable contract,
//! and it matches how a throwing handler already behaves.
//! The fixture sets `limits.cpu_ms` to one second. On v0.3.2 this file fails:
//! `cello deploy` rejects the unknown `limits` key, so the node never boots.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

mod common;
use common::{announced, cello_command, forward_announce};

/// The fixture's CPU budget: a spin must die near it, never near the wall
/// budget, and trivial handlers must never come close to it.
const CPU_LIMIT: Duration = Duration::from_secs(1);
/// longer than any CPU-limit kill, far shorter than the wall budget.
const FAST_ENOUGH: Duration = Duration::from_secs(30);

fn fixture_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/cpu-limit")
        .canonicalize()
        .expect("fixture exists")
}

/// Tempdir for one fixture copy: `/dev/shm` when usable, else the default
/// tempdir.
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

fn copy_dir(src: &Path, dst: &std::path::Path) {
    std::fs::create_dir_all(dst).expect("create fixture dir");
    std::fs::copy(src.join("wrangler.json"), dst.join("wrangler.json"))
        .expect("copy wrangler.json");
    std::fs::copy(src.join("worker.js"), dst.join("worker.js")).expect("copy worker.js");
}

/// A booted `cello dev` and its address. Kills the child on drop, so a
/// failing assertion cannot leak a server onto its port.
struct TestNode {
    child: Child,
    public: String,
}

impl TestNode {
    fn boot(app_project: &std::path::Path) -> Self {
        let mut child = cello_command(app_project, [("NO_COLOR".to_string(), "1".to_string())])
            .arg("dev")
            .arg(app_project)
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
        node.public = poll_until("boot", Duration::from_secs(120), || {
            if let Some(status) = node.child.try_wait().expect("poll child") {
                panic!("cello dev exited during boot: {status}");
            }
            let addr = announced(&announced_lines, "cello listening on ")?;
            probe(&addr, "/ok").then_some(addr)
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

fn get(addr: &str, path: &str) -> Result<(u16, String), String> {
    let mut stream = TcpStream::connect(addr).map_err(|error| format!("connect: {error}"))?;
    stream
        .set_read_timeout(Some(Duration::from_secs(60)))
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

fn probe(addr: &str, path: &str) -> bool {
    matches!(get(addr, path), Ok((200, _)))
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
        std::thread::sleep(Duration::from_millis(200));
    }
}

fn body_json(body: &str) -> serde_json::Value {
    serde_json::from_str(body).unwrap_or_else(|error| panic!("result JSON ({error}): {body}"))
}

fn boot_node(prefix: &str) -> (tempfile::TempDir, TestNode) {
    let dir = fixture_tempdir(prefix);
    copy_dir(&fixture_dir(), dir.path());
    let node = TestNode::boot(dir.path());
    (dir, node)
}

/// A fetch-handler spin dies at the CPU limit with a handler-shaped error,
/// not near the wall budget.
#[test]
fn spin_fails_fast_with_the_cpu_error() {
    let (_dir, node) = boot_node("cpu-limit-spin");
    let start = Instant::now();
    let (status, body) = get(&node.public, "/spin").expect("spin responds");
    let elapsed = start.elapsed();
    assert_eq!(status, 500, "spin answers 500, not {status}: {body}");
    assert!(
        body.contains("CPU"),
        "the spin fails with the CPU error: {body:?}"
    );
    assert!(
        elapsed >= CPU_LIMIT,
        "the spin runs out its budget first ({elapsed:?})"
    );
    assert!(
        elapsed < FAST_ENOUGH,
        "the spin dies at the CPU limit, not the wall budget ({elapsed:?})"
    );
}

/// The CPU failure travels the same path as a handler throw: the status
/// matches, only the message differs.
#[test]
fn cpu_failure_matches_the_throw_shape() {
    let (_dir, node) = boot_node("cpu-limit-shape");
    let (spin_status, _) = get(&node.public, "/spin").expect("spin responds");
    let (throw_status, throw_body) = get(&node.public, "/throw").expect("throw responds");
    assert_eq!(
        spin_status, throw_status,
        "a CPU kill and a throw answer alike (throw: {throw_status} {throw_body:?})"
    );
}

/// The kill is per-event: the object that spun keeps its state and keeps
/// serving, and a request parked behind the spin is answered once the
/// watchdog frees the isolate.
#[test]
fn isolate_recovers_and_other_cells_keep_serving() {
    let (_dir, node) = boot_node("cpu-limit-recover");
    let before = body_json(&get(&node.public, "/do-inc").expect("inc responds").1);
    assert_eq!(before["count"], 1);
    let (status, body) = get(&node.public, "/do-spin").expect("spin responds");
    assert_eq!(status, 500, "object spin answers 500, not {status}: {body}");
    assert!(
        body.contains("CPU"),
        "the object spin fails with the CPU error"
    );
    // The object is not reset: its state survived and it serves again.
    let after = body_json(&get(&node.public, "/do-inc").expect("inc responds").1);
    assert_eq!(
        after["count"],
        before["count"].as_u64().unwrap() + 1,
        "the object kept its state across the kill"
    );
    // Park a request behind a live spin: the isolate wedged by the issue
    // would never answer it.
    let addr = node.public.clone();
    let spin = std::thread::spawn(move || get(&addr, "/spin"));
    std::thread::sleep(Duration::from_millis(500));
    let ok_start = Instant::now();
    let ok = get(&node.public, "/ok").expect("ok responds behind the spin");
    assert_eq!(ok, (200, "ok".to_string()));
    assert!(
        ok_start.elapsed() < FAST_ENOUGH,
        "the parked request is answered once the watchdog frees the isolate"
    );
    let (status, _) = spin.join().expect("spin thread").expect("spin responds");
    assert_eq!(status, 500);
}

/// An alarm-handler spin is terminated and the alarm retries: the counter the
/// handler writes before it spins climbs past one attempt.
#[test]
fn alarm_spin_is_terminated_and_retried() {
    let (_dir, node) = boot_node("cpu-limit-alarm");
    let (status, body) = get(&node.public, "/do-arm").expect("arm responds");
    assert_eq!(status, 200, "arm answers 200, not {status}: {body}");
    poll_until("alarm retry", Duration::from_secs(90), || {
        let (status, body) = get(&node.public, "/do-get").ok()?;
        if status != 200 {
            return None;
        }
        let alarms = body_json(&body)["alarms"].as_u64()?;
        (alarms >= 2).then(|| format!("alarms={alarms}"))
    });
}

/// Wall time is not CPU time: five seconds of sleeping answers untouched
/// under a one-second CPU limit.
#[test]
fn long_async_waits_are_not_charged_cpu() {
    let (_dir, node) = boot_node("cpu-limit-wait");
    let start = Instant::now();
    let (status, body) = get(&node.public, "/wait").expect("wait responds");
    let elapsed = start.elapsed();
    assert_eq!((status, body.as_str()), (200, "waited"));
    assert!(
        elapsed >= Duration::from_secs(5),
        "the handler really waited ({elapsed:?})"
    );
}
