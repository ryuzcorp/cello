// Copyright 2026 Deno Land Inc. Apache-2.0 license.

// A black-box runner, not node code: it boots the binary, copies fixtures,
// and speaks HTTP over raw TCP with wall-clock deadlines.
#![allow(clippy::disallowed_methods)]
//! Upstream denoland/celld#256 (ryuzcorp/cello#323): one object must never
//! run two alarm invocations concurrently. The fixture handler sleeps 4 s
//! under `CELLO_OPERATION_DEADLINE_MS=500`: on 0.3.2 the second
//! operation-deadline expiry retired the firing and re-fired beside the
//! running copy (copies at 0 / ~1.5 s, max concurrency 2). After the fix
//! the expiries only renew the watch and the single copy runs to
//! completion, so the beats never overlap. A genuinely failing alarm must
//! still retry.
//!
//! A black-box runner: it boots `cello dev`, speaks HTTP over raw TCP with
//! wall-clock deadlines, and asserts on the wire log, never on internals.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

fn fixture_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/alarm-single-flight")
        .canonicalize()
        .expect("fixture exists")
}

use super::common;
use common::{announced, cello_command, forward_announce};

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

/// A booted `cello dev` with a 500 ms operation deadline; killed on drop so
/// a failure leaks no port.
struct TestNode {
    child: Child,
    public: String,
}

impl TestNode {
    fn boot(app_project: &Path) -> Self {
        Self::boot_with(app_project, [("CELLO_OPERATION_DEADLINE_MS", "500")])
    }

    fn boot_with(
        app_project: &Path,
        extra_env: impl IntoIterator<Item = (&'static str, &'static str)>,
    ) -> Self {
        let mut env: Vec<(&str, &str)> = vec![("NO_COLOR", "1")];
        env.extend(extra_env);
        let mut child = cello_command(app_project, env)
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
            announced(&announced_lines, "cello listening on ")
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

fn log_slow(addr: &str) -> Result<serde_json::Value, String> {
    let (status, body) = get(addr, "/log-slow")?;
    if status != 200 {
        return Err(format!("GET /log-slow answered {status}: {body}"));
    }
    serde_json::from_str(&body).map_err(|error| format!("/log-slow is not JSON: {error}: {body}"))
}

/// The test only trusts beats: each copy writes its own keys, so concurrent
/// copies cannot corrupt each other's records the way a shared in-memory
/// counter could. Two copies overlap when one's [first beat, last beat or
/// end] interval meets the other's.
fn max_concurrency(log: &serde_json::Value) -> usize {
    let empty = Vec::new();
    let copies = log
        .get("copies")
        .and_then(|copies| copies.as_array())
        .unwrap_or(&empty);
    let mut intervals: Vec<(i64, i64)> = Vec::new();
    for copy in copies {
        let beats = copy
            .get("beats")
            .and_then(|beats| beats.as_array())
            .cloned()
            .unwrap_or_default();
        if beats.is_empty() {
            continue;
        }
        let first = beats
            .iter()
            .filter_map(|beat| beat.as_i64())
            .min()
            .expect("non-empty beats");
        let mut last = beats
            .iter()
            .filter_map(|beat| beat.as_i64())
            .max()
            .expect("non-empty beats");
        if let Some(end) = copy.get("end").and_then(|end| end.as_i64()) {
            last = last.max(end);
        }
        intervals.push((first, last));
    }
    let mut max = 0;
    for i in 0..intervals.len() {
        let (a_start, a_end) = intervals[i];
        let mut concurrent = 0;
        for (b_start, b_end) in &intervals {
            if a_start <= *b_end && *b_start <= a_end {
                concurrent += 1;
            }
        }
        max = max.max(concurrent);
    }
    max
}

#[test]
fn alarm_never_runs_two_copies_concurrently() {
    let fixture = fixture_dir();
    let project = fixture_tempdir("cello-alarm-single-flight-");
    copy_dir(&fixture, project.path());
    let node = TestNode::boot(project.path());

    let (status, _) = get(&node.public, "/arm-slow").expect("arm the slow alarm");
    assert_eq!(status, 200, "arming the slow alarm must succeed");

    // The 4 s handler outlives eight 500 ms deadlines; every expiry only
    // renews the watch, so the single copy runs to completion. Wait for a
    // copy to finish.
    poll_until(
        "slow copy completes",
        Duration::from_secs(40),
        || match log_slow(&node.public) {
            Ok(log) => {
                let done = log
                    .get("copies")
                    .and_then(|copies| copies.as_array())
                    .is_some_and(|copies| {
                        copies
                            .iter()
                            .any(|copy| copy.get("end").is_some_and(|end| !end.is_null()))
                    });
                done.then(String::new)
            }
            Err(_) => None,
        },
    );
    let log = log_slow(&node.public).expect("read the slow log");
    let copies = log
        .get("copies")
        .and_then(|copies| copies.as_array())
        .cloned()
        .unwrap_or_default();
    assert_eq!(
        copies.len(),
        1,
        "the slow alarm must run exactly once, got {log:?}"
    );
    assert_eq!(
        max_concurrency(&log),
        1,
        "two alarm copies ran concurrently: {log:?}"
    );
    // The single copy outlived the deadline many times over: it ran to
    // completion instead of being retired or re-fired.
    let copy = &copies[0];
    let (start, end) = (
        copy.get("start").and_then(|s| s.as_i64()).unwrap_or(-1),
        copy.get("end").and_then(|e| e.as_i64()).unwrap_or(-1),
    );
    assert!(
        end - start >= 3000,
        "the copy must outlive several deadlines, got {log:?}"
    );
}

#[test]
fn failed_alarm_still_retries() {
    let fixture = fixture_dir();
    let project = fixture_tempdir("cello-alarm-fail-retry-");
    copy_dir(&fixture, project.path());
    let node = TestNode::boot(project.path());

    let (status, _) = get(&node.public, "/arm-fail").expect("arm the failing alarm");
    assert_eq!(status, 200, "arming the failing alarm must succeed");

    // A handler that throws re-arms with the backoff (2 s first): the count
    // climbs without any deadline involved.
    poll_until("alarm retries", Duration::from_secs(30), || {
        match get(&node.public, "/log-fail") {
            Ok((200, body)) => {
                let fails = serde_json::from_str::<serde_json::Value>(&body)
                    .ok()
                    .and_then(|log| log.get("fails")?.as_u64());
                fails.filter(|fails| *fails >= 2).map(|_| String::new())
            }
            _ => None,
        }
    });
}

#[test]
fn hung_alarm_fails_at_handler_budget_and_retries() {
    let fixture = fixture_dir();
    let project = fixture_tempdir("cello-alarm-hang-budget-");
    copy_dir(&fixture, project.path());
    // The default operation deadline never fires here; the 2 s handler
    // budget is the only bound on the parked copy.
    let node = TestNode::boot_with(project.path(), [("CELLO_HANDLER_BUDGET_S", "2")]);

    let (status, _) = get(&node.public, "/arm-hang").expect("arm the hanging alarm");
    assert_eq!(status, 200, "arming the hanging alarm must succeed");

    fn log_hang(addr: &str) -> Result<serde_json::Value, String> {
        let (status, body) = get(addr, "/log-hang")?;
        if status != 200 {
            return Err(format!("GET /log-hang answered {status}: {body}"));
        }
        serde_json::from_str(&body)
            .map_err(|error| format!("/log-hang is not JSON: {error}: {body}"))
    }

    // The parked copy dies at the budget and the alarm re-arms with the
    // backoff (2 s first), so a second copy starts. Wait for both.
    poll_until(
        "budget retry starts",
        Duration::from_secs(30),
        || match log_hang(&node.public) {
            Ok(log) => {
                let started = log
                    .get("copies")
                    .and_then(|copies| copies.as_array())
                    .is_some_and(|copies| copies.len() >= 2);
                started.then(String::new)
            }
            Err(_) => None,
        },
    );
    let log = log_hang(&node.public).expect("read the hang log");
    let copies = log
        .get("copies")
        .and_then(|copies| copies.as_array())
        .cloned()
        .unwrap_or_default();
    assert!(
        copies.len() >= 2,
        "the budget-killed copy must be retried, got {log:?}"
    );
    assert_eq!(
        max_concurrency(&log),
        1,
        "two alarm copies ran concurrently: {log:?}"
    );
    // The first copy never finished: the budget tore it down mid-park, so it
    // stopped without writing `end`. The retry starts only after that.
    let mut by_start: Vec<&serde_json::Value> = copies.iter().collect();
    by_start.sort_by_key(|copy| copy.get("start").and_then(|s| s.as_i64()).unwrap_or(0));
    assert!(
        by_start[0].get("end").is_none_or(|end| end.is_null()),
        "the first copy must be budget-killed, not completed: {log:?}"
    );
}
