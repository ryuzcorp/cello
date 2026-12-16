// Shutdown-with-children conformance (T). Apache-2.0.
// A black-box runner, not node code: it boots the real `cello dev` binary,
// holds a caller mid-DO-call over raw TCP, SIGTERMs the node, and requires
// a prompt exit. The caller awaits a 60 s cell sleep with no AbortSignal,
// so only the shutdown publish reaches the callee: the callee must take
// the shutdown branch and tear down. If children instead landed on the
// disconnect branch and survived, they would pin the isolate and the
// supervisor would sit out its 35 s SIGKILL grace — the 25 s bound below
// fails. After the stop the node reboots cleanly from the same state dir.
#![allow(clippy::disallowed_methods)]

use serde_json::Value;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use super::common;
use common::{announced, cello_command, forward_announce};

fn fixture_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/shutdown-children")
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

struct TestNode {
    child: Child,
    public: String,
}

impl TestNode {
    fn boot(project: &Path) -> Self {
        Self::boot_keep(project, true)
    }

    fn boot_keep(project: &Path, clean: bool) -> Self {
        let mut command = cello_command(project, [("CELLO_MAX_STATELESS_ISOLATES", "1")]);
        command
            .arg("dev")
            .arg(project)
            .arg("--port")
            .arg("0")
            .arg("--no-watch");
        if clean {
            command.arg("--clean");
        }
        let mut child = command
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
        node.public = poll_until("shutdown-children boot", Duration::from_secs(180), || {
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
fn shutdown_tears_down_in_flight_children() {
    let fixture = fixture_dir();
    let dir = tempfile::Builder::new()
        .prefix("shutdown-children")
        .tempdir()
        .expect("fixture tempdir");
    let project = dir.path().join("shutdown-children");
    copy_dir(&fixture, &project);
    let mut node = TestNode::boot(&project);

    get_json(&node.public, "/reset");

    // Hold the caller mid-call: its socket stays open so no disconnect
    // interferes — the only abort in play is the shutdown below.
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
    // The handshake must prove the callee is inside its 60 s sleep, not
    // just that the caller dispatched: `started` is written before the
    // call, so SIGTERM on it alone could land with nothing in flight. The
    // cell writes `slow` after entering the sleep; only then is the
    // subtree under test actually held open.
    poll_until("callee reached", Duration::from_secs(60), || {
        let state = get_json(&node.public, "/state");
        (state["started"].as_bool() == Some(true) && state["slow"].as_bool() == Some(true))
            .then(|| "in-sleep".to_string())
    });

    // Shut the node down. Surviving children would pin the isolate and
    // ride the supervisor's 35 s SIGKILL grace; teardown exits promptly.
    #[cfg(unix)]
    unsafe {
        assert_eq!(
            libc::kill(node.child.id() as i32, libc::SIGTERM),
            0,
            "SIGTERM the node"
        );
    }
    let start = Instant::now();
    let status = loop {
        if let Some(status) = node.child.try_wait().expect("poll child") {
            break status;
        }
        if start.elapsed() > Duration::from_secs(25) {
            panic!(
                "node did not stop within 25 s with a call in flight — a child pinned the isolate"
            );
        }
        std::thread::sleep(Duration::from_millis(200));
    };
    drop(run);
    assert!(status.success(), "node stops cleanly: {status}");

    // The state dir survives: a reboot serves again, proving the stop was
    // a teardown and not a wedged runtime.
    let again = TestNode::boot_keep(&project, false);
    let state = get_json(&again.public, "/state");
    assert!(
        state["started"].is_boolean(),
        "rebooted node serves: {state}"
    );
}
