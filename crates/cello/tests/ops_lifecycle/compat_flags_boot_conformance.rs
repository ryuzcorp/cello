// Copyright 2026 Ryuz Corp. Apache-2.0 license.

// A black-box runner, not node code: it boots the binary, copies fixtures,
// and polls TCP with wall-clock deadlines.
#![allow(clippy::disallowed_methods)]

//! Compatibility-date gating regression (#396 review P0): a plain fetch
//! Worker must boot with no compatibility_date and with a date on/after the
//! implied `udp_ingress` enable date, because Cello has no UDP ingress and the
//! implied flag is inert for fetch/DO-only Workers.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::process::{Child, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use super::common;
use common::{announced, cello_command, forward_announce};

fn fixture_tempdir(prefix: &str) -> tempfile::TempDir {
    let mut builder = tempfile::Builder::new();
    builder.prefix(prefix);
    match builder.tempdir_in("/dev/shm") {
        Ok(dir) => dir,
        Err(_) => builder.tempdir().expect("fixture tempdir"),
    }
}

struct TestNode {
    child: Child,
    public: String,
    lines: Arc<Mutex<Vec<String>>>,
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
        let lines = Arc::new(Mutex::new(Vec::new()));
        forward_announce(stderr, Arc::clone(&lines));
        let mut node = Self {
            child,
            public: String::new(),
            lines,
        };
        node.public = poll_until("boot", Duration::from_secs(120), || {
            if let Some(status) = node.child.try_wait().expect("poll child") {
                panic!("cello dev exited during boot: {status}");
            }
            let addr = announced(&node.lines, "cello listening on ")?;
            probe(&addr, "/health").then_some(addr)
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

fn write_project(dir: &Path, wrangler: &str) {
    std::fs::write(
        dir.join("worker.js"),
        "export default { fetch() { return new Response(\"ok\"); } };\n",
    )
    .expect("write worker");
    std::fs::write(dir.join("wrangler.json"), wrangler).expect("write wrangler");
}

#[test]
fn dateless_and_udp_date_fetch_workers_boot() {
    for (name, wrangler) in [
        (
            "dateless",
            r#"{"name": "compat-dateless", "main": "worker.js", "no_bundle": true}"#,
        ),
        (
            "udp-date",
            r#"{"name": "compat-udp-date", "main": "worker.js", "no_bundle": true,
                "compatibility_date": "2026-12-16"}"#,
        ),
    ] {
        let dir = fixture_tempdir(&format!("cello-compat-{name}-"));
        write_project(dir.path(), wrangler);
        let node = TestNode::boot(dir.path());
        let (status, body) = get(&node.public, "/").expect("GET /");
        assert_eq!(status, 200, "{name} GET /: {body}");
        assert_eq!(body, "ok", "{name} GET / body");
    }
}
