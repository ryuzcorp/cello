// D1 client-disconnect conformance (showcase F10). Apache-2.0.

// A black-box runner, not node code: it boots the real `cello dev` binary,
// replays HTTP over raw TCP, and polls observable state with wall-clock
// deadlines, so the execution boundary's injected clock/filesystem/async
// rules do not apply to it.
#![allow(clippy::disallowed_methods)]

//! A client that hangs up must not abort an in-flight D1 batch.
//!
//! Workerd semantics (the F10 ground truth): a client disconnect fires the
//! request's abort signal, but ordinary work keeps running — timers and I/O
//! complete. So a `db.batch()` in flight when the browser goes away must
//! still commit, and the handler must run to its end.
//!
//! The fixture's `/run` loops single-statement D1 batches until a stop flag
//! appears. The harness disconnects `/run` once laps are visible — the
//! disconnect provably lands mid-loop, with a batch in flight or about to
//! start — then sets the stop flag and requires the run to finish: every
//! lap and the done marker must land.
//!
//! Fails today: the disconnect rejects the pending batch op with
//! `D1_ERROR: The client has disconnected` (js `cancel` rejects every refed
//! op of an entry with no `waitUntil`/stream/gate), the handler throws, and
//! the done marker never lands.

mod common;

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
        .join("tests/fixtures/d1-disconnect")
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
        node.public = poll_until("d1-disconnect boot", Duration::from_secs(180), || {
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

fn laps_and_done(addr: &str) -> Option<(u64, bool)> {
    let state = get_json(addr, "/state");
    Some((state["laps"].as_u64()?, state["done"].as_bool()?))
}

#[test]
fn d1_batch_survives_client_disconnect() {
    let fixture = fixture_dir();
    let dir = tempfile::Builder::new()
        .prefix("d1-disconnect")
        .tempdir()
        .expect("fixture tempdir");
    let project = dir.path().join("d1-disconnect");
    copy_dir(&fixture, &project);
    let node = TestNode::boot(&project);

    get_json(&node.public, "/setup");

    // Start the batch loop and hold its socket: the reader thread owns a
    // clone, so the main thread can disconnect mid-loop by shutting the
    // socket down — the closest a harness gets to a browser going away.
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
    let mut run_reader = run.try_clone().expect("clone /run socket");
    let run_reply = std::thread::spawn(move || {
        let mut raw = String::new();
        (run_reader.read_to_string(&mut raw), raw)
    });

    // Laps visible means the handler is alive mid-loop with D1 batches in
    // flight; only then can the disconnect land mid-batch instead of
    // before dispatch (a refusal) or after the done marker (a no-op).
    poll_until("laps visible", Duration::from_secs(60), || {
        let (laps, _) = laps_and_done(&node.public)?;
        (laps >= 5).then(|| laps.to_string())
    });
    let (laps_at_disconnect, _) = laps_and_done(&node.public).expect("state answers at disconnect");

    // The client goes away. Workerd fires request.signal here and lets the
    // in-flight batch commit; the handler must run on to the stop flag.
    run.shutdown(Shutdown::Both).expect("shut down /run socket");

    // Stop the loop and require it to finish: the done marker lands only
    // if the handler survived the disconnect and kept batching.
    get_json(&node.public, "/stop");
    poll_until(
        "run finishes after disconnect",
        Duration::from_secs(60),
        || {
            let (laps, done) = laps_and_done(&node.public)?;
            done.then(|| laps.to_string())
        },
    );
    let (laps_final, done) = laps_and_done(&node.public).expect("final state answers");
    assert!(done, "the done marker must land after a client disconnect");
    assert!(
        laps_final > laps_at_disconnect,
        "D1 batches must keep committing after the client disconnects \
         (laps at disconnect {laps_at_disconnect}, final {laps_final}): \
         the in-flight batch was rejected instead of completing"
    );

    let (read_result, _) = run_reply.join().expect("join /run reader");
    drop((run, read_result));
}
