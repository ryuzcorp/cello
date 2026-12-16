// Modified by Ryuz Corp (Cello): a handshake that finishes after its dialing
// Durable Object runtime was reset must close the peer with 1012 (#370).
// Apache-2.0.

// A black-box runner, not node code: it boots the binary, copies fixtures,
// and polls TCP with wall-clock deadlines.
#![allow(clippy::disallowed_methods)]

//! #370: an outbound WebSocket handshake that finishes after its Durable
//! Object was reset attached to the replacement instance: the late open was
//! dispatched into a cell that never dialed, and the peer saw an abnormal
//! 1006 when the discarded op's reply failed.
//!
//! The cell epoch stays 1 across a reset and its reactivation, and the
//! object's isolate can serve the replacement too, so the dialer is not
//! identified by either. The fix carries the dialing runtime activation with
//! the socket and asks whether the operation that awaits the dial is still
//! there; when either is gone the peer is closed with 1012 ("initiating
//! runtime stopped") and nothing is registered into the replacement.
//!
//! The reset is reached the only black-box way (do-block-limit, #261): a
//! `blockConcurrencyWhile` body past `CELLO_TEST_BLOCK_LIMIT_MS`, which
//! terminates the event and resets the object while its `waitUntil` dial is
//! still waiting for a slow peer's 101.
//!
//! The second leg dials from a facet hosted in a dynamically loaded Worker.
//! That facet's isolate holds only the facet's own cell record, so the root
//! cell's activation is not readable there: the dial must carry the
//! activation the facet inherited when it opened, or the late handshake has
//! no witness and ends as an untyped refusal (1006).

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use super::common;
use common::{announced, cello_command, forward_announce};

/// The shortened block limit the node is given. Long enough that the reset
/// happens on the limit, short enough that the 2 s handshake below outlives
/// it with room for a loaded machine.
const LIMIT_MS: u64 = 150;

/// How long the peer holds its 101. The dial is in flight across the reset
/// and the replacement's reactivation, and lands well after both.
const PEER_DELAY_MS: u64 = 2000;

fn fixture_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/ws-reset-handshake")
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
        let limit = LIMIT_MS.to_string();
        let mut child = cello_command(
            project,
            [
                ("NO_COLOR", "1"),
                ("CELLO_TEST_WAIT", "1"),
                ("CELLO_TEST_BLOCK_LIMIT_MS", &limit),
            ],
        )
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
        node.public = poll_until("boot", Duration::from_secs(120), || {
            if let Some(status) = node.child.try_wait().expect("poll child") {
                panic!("cello dev exited during boot: {status}");
            }
            let addr = announced(&announced_lines, "cello listening on ")?;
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

fn body_json(addr: &str, path: &str) -> serde_json::Value {
    let (status, body) = get(addr, path).unwrap_or_else(|error| panic!("GET {path}: {error}"));
    assert_eq!(status, 200, "GET {path}: {body}");
    serde_json::from_str(&body).expect("JSON body")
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

/// workerd's own message, word for word: the reset the limit performs.
const LIMIT_MESSAGE: &str = "A call to blockConcurrencyWhile() in a Durable Object waited for too long. The call was canceled and the Durable Object was reset.";

#[test]
fn a_facet_handshake_finishing_after_its_root_was_reset_closes_the_peer_with_1012() {
    let fixture = fixture_dir();
    let project = fixture_tempdir("cello-ws-facet-reset-handshake-");
    copy_dir(&fixture, project.path());
    let node = TestNode::boot(project.path());

    // The facet dials inside its own event and waits on the peer.
    let (status, body) = get(&node.public, &format!("/facet-start?delay={PEER_DELAY_MS}"))
        .expect("GET /facet-start");
    assert_eq!(status, 200, "the facet starts at once: {body}");

    // The root's block limit breaks its event and resets it under the facet's
    // still-pending handshake.
    let (status, body) = get(&node.public, "/reset").expect("GET /reset");
    assert_eq!(status, 500, "the limit breaks the root's event: {body}");
    assert!(
        body.contains(LIMIT_MESSAGE),
        "the caller receives the limit rejection: {body}"
    );
    let (status, body) = get(&node.public, "/ping").expect("GET /ping");
    assert_eq!(status, 200, "the root answers again: {body}");

    let last = poll_until("late facet handshake", Duration::from_secs(20), || {
        let last = body_json(&node.public, "/last")["last"].clone();
        (!last.is_null()).then(|| last.to_string())
    });
    let last: serde_json::Value = serde_json::from_str(&last).expect("close record");
    assert_eq!(
        last["code"], 1012,
        "the peer learns the facet's dialer is gone: {last}"
    );
    assert_eq!(last["clean"], true, "the close is a real frame: {last}");
    assert_eq!(
        last["reason"], "initiating runtime stopped",
        "the close names why: {last}"
    );
}

#[test]
fn a_handshake_finishing_after_its_runtime_was_reset_closes_the_peer_with_1012() {
    let fixture = fixture_dir();
    let project = fixture_tempdir("cello-ws-reset-handshake-");
    copy_dir(&fixture, project.path());
    let node = TestNode::boot(project.path());

    // Control: a dial of the runtime that is still alive opens normally, so
    // the check below cannot pass by refusing every outbound socket.
    let live = body_json(&node.public, "/dial-now");
    assert_eq!(
        live["upgraded"], true,
        "a live runtime's dial opens: {live}"
    );

    // The dial starts inside the event and waits on a peer that answers its
    // upgrade only after `PEER_DELAY_MS`.
    let (status, body) =
        get(&node.public, &format!("/start?delay={PEER_DELAY_MS}")).expect("GET /start");
    assert_eq!(status, 200, "the dialing event answers at once: {body}");

    // The block limit breaks the event that dialed and resets the object.
    // The cell's epoch, and even its isolate, survive both.
    let (status, body) = get(&node.public, "/reset").expect("GET /reset");
    assert_eq!(status, 500, "the limit breaks the event: {body}");
    assert!(
        body.contains(LIMIT_MESSAGE),
        "the caller receives the limit rejection: {body}"
    );

    // The replacement instance is live before the peer answers the upgrade.
    let (status, body) = get(&node.public, "/ping").expect("GET /ping");
    assert_eq!(status, 200, "the replacement answers: {body}");

    // The peer records the end of the dialed socket once the handshake has
    // landed. 1012 says the runtime that asked for it is gone; the discarded
    // op's replacement must never receive the socket (that showed up here as
    // an abnormal 1006).
    let last = poll_until("late handshake", Duration::from_secs(20), || {
        let last = body_json(&node.public, "/last")["last"].clone();
        (!last.is_null()).then(|| last.to_string())
    });
    let last: serde_json::Value = serde_json::from_str(&last).expect("close record");
    assert_eq!(
        last["code"], 1012,
        "the peer learns the dialing runtime stopped: {last}"
    );
    assert_eq!(last["clean"], true, "the close is a real frame: {last}");
    assert_eq!(
        last["reason"], "initiating runtime stopped",
        "the close names why: {last}"
    );
}
