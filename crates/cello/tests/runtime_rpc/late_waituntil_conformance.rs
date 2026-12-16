// First-`waitUntil`-after-disconnect conformance (L1). Apache-2.0.
// A black-box runner, not node code: it boots the real `cello dev` binary,
// replays HTTP over raw TCP, and polls observable state with wall-clock
// deadlines, so the execution boundary's injected clock/filesystem/async
// rules do not apply to it.
//
// The handler registers no `waitUntil` before the client disconnects, then
// registers background work through both the `ctx` method and the imported
// function. Workerd accepts and runs both (flag off); Cello must match:
// the disconnect harvests the event frame but reopens the late list for the
// still-running handler. Pinned in
// scripts/workerd-diff/transcripts/disconnect (cases.lateWait).
#![allow(clippy::disallowed_methods)]

use serde_json::Value;
use std::io::{Read, Write};
use std::net::{Shutdown, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use super::common;
use common::{announced, cello_command, forward_announce};

fn fixture_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/late-waituntil")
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
            std::fs::copy(entry.path(), to).expect("copy fixture file");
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
        node.public = poll_until("late-waituntil boot", Duration::from_secs(180), || {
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
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// One complete HTTP/1.1 exchange, for the fixture's JSON routes.
fn get(addr: &str, path: &str) -> Result<(u16, String), String> {
    let mut stream = TcpStream::connect(addr).map_err(|error| format!("connect: {error}"))?;
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .map_err(|error| format!("timeout: {error}"))?;
    let wire = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    stream
        .write_all(wire.as_bytes())
        .map_err(|error| format!("write: {error}"))?;
    let mut raw = String::new();
    stream
        .read_to_string(&mut raw)
        .map_err(|error| format!("read: {error}"))?;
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

#[test]
fn first_wait_until_after_disconnect_runs() {
    let fixture = fixture_dir();
    let dir = tempfile::Builder::new()
        .prefix("late-waituntil")
        .tempdir()
        .expect("fixture tempdir");
    let project = dir.path().join("late-waituntil");
    copy_dir(&fixture, &project);
    let node = TestNode::boot(&project);

    get_json(&node.public, "/reset");

    // Hold /run open past the sleep's start, then go away with no
    // waitUntil registered yet — the closest a harness gets to a browser
    // going away mid-handler.
    let mut run = TcpStream::connect(&node.public).expect("connect /run");
    run.set_read_timeout(Some(Duration::from_secs(120)))
        .expect("run read timeout");
    run.write_all(
        format!(
            "GET /run HTTP/1.1\r\nHost: {}\r\nConnection: close\r\nAccept: */*\r\n\r\n",
            node.public
        )
        .as_bytes(),
    )
    .expect("write /run");
    poll_until("handler started", Duration::from_secs(60), || {
        let state = get_json(&node.public, "/state");
        state["started"].as_bool()?.then(|| "started".to_string())
    });

    // The client goes away. Workerd accepts the post-disconnect waitUntil
    // calls and runs the work; the handler must do the same.
    run.shutdown(Shutdown::Both).expect("shut down /run socket");
    drop(run);

    poll_until(
        "waitUntil work lands after disconnect",
        Duration::from_secs(60),
        || {
            let state = get_json(&node.public, "/state");
            (state["done"].as_bool()?
                && state["wuCtx"].as_bool()?
                && state["wuImported"].as_bool()?)
            .then(|| "waited".to_string())
        },
    );
}
