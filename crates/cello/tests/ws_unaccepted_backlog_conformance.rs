// Modified by Ryuz Corp (Cello): unaccepted WebSocket backlogs are bounded
// per cell and released with their residency (cellDST #151 follow-up).
// Apache-2.0.

// A black-box runner, not node code: it boots the binary, copies fixtures,
// and speaks HTTP over TCP with wall-clock deadlines.
#![allow(clippy::disallowed_methods)]

//! One resident Durable Object dials an upgrade for each request and never
//! accepts it, while the peer sends 2 MiB and stays open. The per-socket
//! bound alone lets that cell hold one backlog per dial for as long as it is
//! resident (40 dials held 40 MiB); the backlog budget is per cell, so once
//! the cell's held bytes reach the per-message cap the socket that crosses it
//! closes with 1009 and gives its bytes back. The peer records that code,
//! which is the observable half of "bounded and released".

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
        .join("tests/fixtures/ws-unaccepted")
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

fn codes(node: &TestNode) -> serde_json::Map<String, serde_json::Value> {
    let (status, body) = get(&node.public, "/codes").expect("/codes");
    assert_eq!(status, 200, "/codes: {body}");
    serde_json::from_str(&body).expect("codes json")
}

#[test]
fn unaccepted_upgrade_backlogs_are_bounded_per_cell() {
    let (_dir, node) = boot();
    // Each dial holds 2 MiB for a caller that never accepts.
    for _ in 0..30 {
        let (status, body) = get(&node.public, "/dial").expect("dial");
        assert_eq!(status, 200, "/dial: {body}");
    }
    let start = Instant::now();
    loop {
        let seen = codes(&node);
        let refused = seen
            .get("1009")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0);
        if refused > 0 {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(20),
            "no backlog refusal at the peer within the deadline: {seen:?}"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}
