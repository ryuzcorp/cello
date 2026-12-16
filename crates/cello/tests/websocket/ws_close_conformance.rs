// Copyright 2026 Deno Land Inc. Apache-2.0 license.
//
// Modified by Ryuz Corp (Cello): server-initiated close regression test (upstream #279).

// A black-box runner, not node code: it boots the binary, copies fixtures,
// and speaks raw WebSocket framing over TCP with wall-clock deadlines.
#![allow(clippy::disallowed_methods)]

//! Upstream denoland/celld#279: a Worker that accepted the server end of a
//! `WebSocketPair` and later called `server.close(code, reason)` never
//! closed the client's socket. The close-code validation rejected every
//! code outside 1000/3000-4999 — including the 1008 policy-violation close
//! the Worker used — so the listener threw and no close frame was ever
//! sent. The validation now matches workerd's sendable range.

use base64::Engine as _;
use sha1::{Digest, Sha1};
use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

fn fixture_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/ws-close")
        .canonicalize()
        .expect("fixture exists")
}

use super::common;
use common::{announced, cello_command, forward_announce};

/// Tempdir for one fixture copy: `/dev/shm` when usable, else the
/// default tempdir.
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
    internal: String,
}

impl TestNode {
    fn boot(app_project: &Path) -> Self {
        Self::boot_with_env(app_project, &[])
    }

    fn boot_with_env(app_project: &Path, extra: &[(&str, &str)]) -> Self {
        let mut envs: Vec<(&str, &str)> = vec![("NO_COLOR", "1")];
        envs.extend_from_slice(extra);
        let mut child = cello_command(app_project, envs)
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
            internal: String::new(),
        };
        node.public = poll_until("boot", Duration::from_secs(120), || {
            if let Some(status) = node.child.try_wait().expect("poll child") {
                panic!("cello dev exited during boot: {status}");
            }
            let addr = announced(&announced_lines, "cello listening on ")?;
            probe(&addr, "/health").then_some(addr)
        });
        node.internal = poll_until("internal boot", Duration::from_secs(120), || {
            announced(&announced_lines, "cello internal listening on ")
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

fn read_exact(stream: &mut TcpStream, mut len: usize, what: &str, path: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(len);
    let mut chunk = [0u8; 1024];
    while len > 0 {
        let take = chunk.len().min(len);
        let read = stream
            .read(&mut chunk[..take])
            .unwrap_or_else(|error| panic!("{path} {what} read: {error}"));
        assert!(read > 0, "{path} {what}: connection closed");
        out.extend_from_slice(&chunk[..read]);
        len -= read;
    }
    out
}

fn read_head(stream: &mut TcpStream, path: &str) -> String {
    let mut head = Vec::new();
    loop {
        let byte = read_exact(stream, 1, "handshake", path);
        head.push(byte[0]);
        if head.ends_with(b"\r\n\r\n") {
            break;
        }
        assert!(head.len() < 8192, "{path}: handshake head too long");
    }
    String::from_utf8(head).expect("handshake head utf8")
}

/// Handshake, send "hi", and read frames until the close frame, returning
/// its code and reason.
fn await_server_close(addr: &str, path: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(20)))
        .expect("read timeout");
    let wire = format!(
        "GET {path} HTTP/1.1\r\nHost: {addr}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n"
    );
    stream.write_all(wire.as_bytes()).expect("write handshake");
    let head = read_head(&mut stream, path);
    let status = head.lines().next().expect("status line").to_string();
    assert!(
        status.contains("101"),
        "{path}: expected 101 upgrade, got: {status} ({head})"
    );
    let mask = [0x11u8, 0x22, 0x33, 0x44];
    let payload = b"hi";
    let mut frame = vec![0x81u8, 0x80 | payload.len() as u8];
    frame.extend_from_slice(&mask);
    frame.extend(payload.iter().enumerate().map(|(i, b)| b ^ mask[i % 4]));
    stream.write_all(&frame).expect("write frame");
    loop {
        let hdr = read_exact(&mut stream, 2, "frame header", path);
        let opcode = hdr[0] & 0x0f;
        let mut len = (hdr[1] & 0x7f) as usize;
        if len == 126 {
            let ext = read_exact(&mut stream, 2, "frame length", path);
            len = u16::from_be_bytes([ext[0], ext[1]]) as usize;
        } else {
            assert!(len < 126, "{path}: unexpected 64-bit frame length");
        }
        assert_eq!(hdr[1] & 0x80, 0, "{path}: server frame must not be masked");
        let body = read_exact(&mut stream, len, "frame body", path);
        if opcode == 0x8 {
            assert!(body.len() >= 2, "{path}: short close frame");
            let code = u16::from_be_bytes([body[0], body[1]]);
            let reason = String::from_utf8(body[2..].to_vec()).expect("close reason utf8");
            return (code, reason);
        }
        assert!(
            opcode == 0x1 || opcode == 0x2,
            "{path}: expected data or close, got opcode {opcode}"
        );
    }
}

fn ws_connect(addr: &str, path: &str) -> TcpStream {
    let mut stream = TcpStream::connect(addr).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .expect("read timeout");
    let wire = format!(
        "GET {path} HTTP/1.1\r\nHost: {addr}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n"
    );
    stream.write_all(wire.as_bytes()).expect("write handshake");
    let head = read_head(&mut stream, path);
    assert!(
        head.lines().next().is_some_and(|line| line.contains("101")),
        "{path}: expected 101 upgrade, got: {head}"
    );
    stream
}

/// Close a client TCP stream with SO_LINGER=0 so the kernel sends RST
/// instead of FIN: the transport failure the host must distinguish from a
/// clean half-close.
fn tcp_reset(stream: TcpStream) {
    use std::os::fd::AsRawFd;
    let linger = libc::linger {
        l_onoff: 1,
        l_linger: 0,
    };
    let result = unsafe {
        libc::setsockopt(
            stream.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_LINGER,
            &linger as *const _ as *const libc::c_void,
            std::mem::size_of::<libc::linger>() as libc::socklen_t,
        )
    };
    assert_eq!(result, 0, "setsockopt SO_LINGER");
    drop(stream);
}

fn send_client_frame(stream: &mut TcpStream, opcode: u8, payload: &[u8]) {
    const MASK: [u8; 4] = [0x11, 0x22, 0x33, 0x44];
    let mut frame = vec![0x80 | opcode];
    assert!(payload.len() < 126);
    frame.push(0x80 | payload.len() as u8);
    frame.extend_from_slice(&MASK);
    frame.extend(payload.iter().enumerate().map(|(i, b)| b ^ MASK[i % 4]));
    stream.write_all(&frame).expect("write client frame");
}

fn read_server_frame(stream: &mut TcpStream, path: &str) -> (u8, Vec<u8>) {
    let hdr = read_exact(stream, 2, "frame header", path);
    let opcode = hdr[0] & 0x0f;
    let mut len = (hdr[1] & 0x7f) as usize;
    if len == 126 {
        let ext = read_exact(stream, 2, "frame length", path);
        len = u16::from_be_bytes([ext[0], ext[1]]) as usize;
    } else if len == 127 {
        let ext = read_exact(stream, 8, "frame length", path);
        len = u64::from_be_bytes([
            ext[0], ext[1], ext[2], ext[3], ext[4], ext[5], ext[6], ext[7],
        ]) as usize;
    }
    assert_eq!(hdr[1] & 0x80, 0, "{path}: server frame must not be masked");
    (opcode, read_exact(stream, len, "frame body", path))
}

fn events(addr: &str, name: &str) -> Vec<serde_json::Value> {
    let (status, body) = get(addr, &format!("/events?name={name}"))
        .unwrap_or_else(|error| panic!("GET /events?name={name}: {error}"));
    assert_eq!(status, 200, "{name}: {body}");
    serde_json::from_str(&body).expect("events json")
}

fn await_events(addr: &str, name: &str) -> Vec<serde_json::Value> {
    let start = Instant::now();
    loop {
        let list = events(addr, name);
        if !list.is_empty() {
            return list;
        }
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "{name}: no close event arrived"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn socket_state(addr: &str, name: &str) -> serde_json::Value {
    let (status, body) =
        get(addr, &format!("/state?name={name}")).unwrap_or_else(|e| panic!("/state: {e}"));
    assert_eq!(status, 200, "/state: {body}");
    serde_json::from_str::<serde_json::Value>(&body).expect("state json")["state"].clone()
}

fn close_code(frame: &(u8, Vec<u8>)) -> (u16, String) {
    assert_eq!(frame.0, 0x8, "expected a close frame");
    assert!(frame.1.len() >= 2, "short close frame");
    (
        u16::from_be_bytes([frame.1[0], frame.1[1]]),
        String::from_utf8(frame.1[2..].to_vec()).expect("close reason utf8"),
    )
}

#[test]
fn server_close_reaches_the_client() {
    let fixture = fixture_dir();
    let project = fixture_tempdir("cello-ws-close-");
    copy_dir(&fixture, project.path());
    let node = TestNode::boot(project.path());

    // The sendable range accepts the policy-violation close and the
    // application range, and still refuses reserved and out-of-range codes.
    for (code, allowed) in [(1008, true), (3000, true), (1005, false), (999, false)] {
        let (status, body) = get(&node.public, &format!("/validate?code={code}"))
            .unwrap_or_else(|error| panic!("GET /validate?code={code}: {error}"));
        assert_eq!(status, 200, "GET /validate?code={code}: {body}");
        let threw_null = body.contains("\"threw\":null");
        assert_eq!(
            threw_null, allowed,
            "close({code}): expected allowed={allowed}, got {body}"
        );
    }

    // Pre-fix the client hung here: the message listener threw on the
    // 1008 close, so no close frame ever arrived.
    let (code, reason) = await_server_close(&node.public, "/");
    assert_eq!(code, 1008, "close code");
    assert_eq!(reason, "refused", "close reason");
}

/// One 20 MiB binary message through the tenant pump echoes intact instead of
/// ending the socket loudly with 1011: the otherwise-empty read stage and the
/// output channel each admit one message up to the message cap. Reverting
/// the head exemption ends this with 1011, so it fails before the fix.
#[test]
fn large_message_passes_an_idle_pump() {
    const PATH: &str = "/big-echo";
    const BIG: usize = 20 * 1024 * 1024;
    let fixture = fixture_dir();
    let project = fixture_tempdir("cello-ws-big-");
    copy_dir(&fixture, project.path());
    let node = TestNode::boot(project.path());

    let mut stream = TcpStream::connect(node.public.as_str()).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(180)))
        .expect("read timeout");
    let wire = format!(
        "GET {PATH} HTTP/1.1\r\nHost: {addr}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n",
        addr = node.public,
    );
    stream.write_all(wire.as_bytes()).expect("write handshake");
    let head = read_head(&mut stream, PATH);
    assert!(
        head.lines().next().is_some_and(|line| line.contains("101")),
        "{PATH}: expected 101 upgrade, got: {head}"
    );
    // One masked binary frame with a 64-bit length and a checkable pattern.
    let mask = [0x11u8, 0x22, 0x33, 0x44];
    let mut frame = vec![0x82u8, 0xFF];
    frame.extend_from_slice(&(BIG as u64).to_be_bytes());
    frame.extend_from_slice(&mask);
    frame.reserve(BIG);
    for i in 0..BIG {
        frame.push((i % 251) as u8 ^ mask[i % 4]);
    }
    stream.write_all(&frame).expect("write frame");
    drop(frame);
    // The echo arrives whole; a close frame first means the pump ended the
    // socket loudly instead of staging the message.
    loop {
        let hdr = read_exact(&mut stream, 2, "frame header", PATH);
        let opcode = hdr[0] & 0x0f;
        let mut len = (hdr[1] & 0x7f) as u64;
        if len == 126 {
            let ext = read_exact(&mut stream, 2, "frame length", PATH);
            len = u16::from_be_bytes([ext[0], ext[1]]) as u64;
        } else if len == 127 {
            let ext = read_exact(&mut stream, 8, "frame length", PATH);
            len = u64::from_be_bytes([
                ext[0], ext[1], ext[2], ext[3], ext[4], ext[5], ext[6], ext[7],
            ]);
        }
        assert_eq!(hdr[1] & 0x80, 0, "{PATH}: server frame must not be masked");
        let body = read_exact(&mut stream, len as usize, "frame body", PATH);
        match opcode {
            0x2 => {
                assert_eq!(body.len(), BIG, "{PATH}: echo length");
                assert!(
                    body.iter().enumerate().all(|(i, b)| *b == (i % 251) as u8),
                    "{PATH}: echo payload is intact"
                );
                return;
            }
            0x8 => {
                let code = u16::from_be_bytes([body[0], body[1]]);
                panic!("{PATH}: pump closed the socket with {code} instead of echoing");
            }
            _ => continue,
        }
    }
}

#[test]
fn local_close_waits_for_peer_close_or_transport_failure() {
    let fixture = fixture_dir();
    let project = fixture_tempdir("cello-ws-local-");
    copy_dir(&fixture, project.path());
    let node = TestNode::boot(project.path());
    const DISCONNECT: &str = "WebSocket disconnected without sending Close frame.";

    // A silent peer keeps the server socket CLOSING with no close/error event.
    let mut silent = ws_connect(&node.public, "/local-close?name=silent");
    send_client_frame(&mut silent, 0x1, b"hi");
    assert_eq!(
        close_code(&read_server_frame(&mut silent, "silent")),
        (4001, "local".to_string())
    );
    assert_eq!(socket_state(&node.public, "silent"), serde_json::json!(2));
    std::thread::sleep(Duration::from_millis(250));
    assert!(events(&node.public, "silent").is_empty());
    drop(silent);
    let got = await_events(&node.public, "silent");
    assert_eq!(got.len(), 1, "only the peer's transport failure: {got:?}");
    assert_eq!(got[0]["event"], "close");
    assert_eq!(got[0]["code"], 1006);
    assert_eq!(got[0]["reason"], DISCONNECT);
    assert_eq!(got[0]["wasClean"], false);

    // A peer that answers with a different code reports the peer's code and
    // reason, clean.
    let mut different = ws_connect(&node.public, "/local-close?name=different");
    send_client_frame(&mut different, 0x1, b"hi");
    assert_eq!(
        close_code(&read_server_frame(&mut different, "different")),
        (4001, "local".to_string())
    );
    let mut reply = vec![0x0f, 0xa2]; // 4002
    reply.extend_from_slice(b"peer");
    send_client_frame(&mut different, 0x8, &reply);
    let got = await_events(&node.public, "different");
    assert_eq!(got.len(), 1, "close only, no error: {got:?}");
    assert_eq!(got[0]["event"], "close");
    assert_eq!(got[0]["code"], 4002);
    assert_eq!(got[0]["reason"], "peer");
    assert_eq!(got[0]["wasClean"], true);
}

#[test]
fn peer_drop_without_close_is_1006_without_an_error_event() {
    let fixture = fixture_dir();
    let project = fixture_tempdir("cello-ws-drop-");
    copy_dir(&fixture, project.path());
    let node = TestNode::boot(project.path());
    let mut stream = ws_connect(&node.public, "/peer-drop?name=drop");
    send_client_frame(&mut stream, 0x1, b"hi");
    let _ = stream.shutdown(Shutdown::Both);
    drop(stream);
    let got = await_events(&node.public, "drop");
    assert_eq!(got.len(), 1, "no extra error event: {got:?}");
    assert_eq!(got[0]["event"], "close", "wrong event: {got:?}");
    assert_eq!(got[0]["code"], 1006);
    assert_eq!(
        got[0]["reason"],
        "WebSocket disconnected without sending Close frame."
    );
    assert_eq!(got[0]["wasClean"], false);
}

#[test]
fn manual_reply_mode_never_auto_echoes_and_sends_the_app_close() {
    let fixture = fixture_dir();
    let project = fixture_tempdir("cello-ws-manual-");
    copy_dir(&fixture, project.path());
    let node = TestNode::boot(project.path());

    // The app's close reply replaces the incoming close contents.
    let mut reply = ws_connect(&node.public, "/manual?name=reply&mode=reply");
    send_client_frame(&mut reply, 0x8, &[0x0f, 0xa1, b'i', b'n']);
    assert_eq!(
        close_code(&read_server_frame(&mut reply, "reply")),
        (4003, "custom".to_string())
    );
    let got = await_events(&node.public, "reply");
    assert_eq!(got[0]["event"], "close");
    assert_eq!(got[0]["code"], 4001);
    assert_eq!(got[0]["reason"], "in");

    // No app reply means no close frame at all, not an automatic echo.
    let mut silent = ws_connect(&node.public, "/manual?name=silent&mode=silent");
    send_client_frame(&mut silent, 0x8, &[0x0f, 0xa1, b'i', b'n']);
    silent
        .set_read_timeout(Some(Duration::from_millis(350)))
        .expect("short timeout");
    let mut byte = [0u8; 1];
    let read = silent.read(&mut byte);
    assert!(
        matches!(
            &read,
            Err(error)
                if error.kind() == std::io::ErrorKind::WouldBlock
                    || error.kind() == std::io::ErrorKind::TimedOut
        ),
        "manual mode auto-echoed a close frame: {read:?}"
    );
}
fn sock_log(addr: &str, name: &str) -> Vec<serde_json::Value> {
    let (status, body) = get(addr, &format!("/sock/log?name={name}"))
        .unwrap_or_else(|error| panic!("GET /sock/log?name={name}: {error}"));
    assert_eq!(status, 200, "log {name}: {body}");
    serde_json::from_str(&body).expect("log json")
}

fn await_sock_log(addr: &str, name: &str) -> Vec<serde_json::Value> {
    let start = Instant::now();
    loop {
        let rows = sock_log(addr, name);
        if !rows.is_empty() {
            return rows;
        }
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "{name}: no DO event logged"
        );
        std::thread::sleep(Duration::from_millis(30));
    }
}

fn http_get_timeout(addr: &str, path: &str, timeout: Duration) -> Result<(u16, String), String> {
    let mut stream = TcpStream::connect(addr).map_err(|error| format!("connect: {error}"))?;
    stream
        .set_read_timeout(Some(timeout))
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

struct RawDialServer {
    ws_url: String,
    http_url: String,
    received: Arc<Mutex<Vec<u8>>>,
    saw_eof: Arc<Mutex<bool>>,
    handle: Option<thread::JoinHandle<()>>,
}

impl RawDialServer {
    fn start() -> Self {
        Self::start_with(true)
    }

    fn start_with(wait_ready: bool) -> Self {
        Self::start_with_close(wait_ready, 1003, "remote", Duration::from_millis(800))
    }

    fn start_with_close(
        wait_ready: bool,
        close_code: u16,
        close_reason: &str,
        linger: Duration,
    ) -> Self {
        let mut payload = close_code.to_be_bytes().to_vec();
        payload.extend_from_slice(close_reason.as_bytes());
        Self::start_with_payload(wait_ready, payload, linger)
    }

    fn start_with_payload(wait_ready: bool, close_payload: Vec<u8>, linger: Duration) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind raw dial server");
        let port = listener.local_addr().expect("dial server addr").port();
        let received = Arc::new(Mutex::new(Vec::new()));
        let sink = received.clone();
        let saw_eof = Arc::new(Mutex::new(false));
        let eof_sink = saw_eof.clone();
        let handle = thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept dial");
            stream
                .set_read_timeout(Some(Duration::from_secs(3)))
                .expect("handshake timeout");
            let mut head = Vec::new();
            let mut buf = [0u8; 1024];
            while !head.windows(4).any(|window| window == b"\r\n\r\n") {
                let read = stream.read(&mut buf).expect("read handshake");
                if read == 0 {
                    return;
                }
                head.extend_from_slice(&buf[..read]);
            }
            let head = String::from_utf8_lossy(&head);
            let key = head
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("sec-websocket-key")
                        .then(|| value.trim().to_string())
                })
                .unwrap_or_default();
            let mut hasher = Sha1::new();
            hasher.update(key.as_bytes());
            hasher.update(b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11");
            let accept = base64::engine::general_purpose::STANDARD.encode(hasher.finalize());
            let response = format!(
                "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n\
                 Connection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
            );
            let mut frame = vec![0x88, close_payload.len() as u8];
            frame.extend_from_slice(&close_payload);
            // Optionally wait for the client's ready text frame, so its
            // accept() policy is installed before the server sends Close.
            // Otherwise coalesce the 101 handshake and Close frame into a
            // single write so OS thread preemption cannot let the client
            // retire the request before the Close frame hits the socket.
            if wait_ready {
                stream.write_all(response.as_bytes()).expect("101 write");
                loop {
                    let header = read_exact(&mut stream, 2, "dial frame header", "raw-dial");
                    let opcode = header[0] & 0x0f;
                    let masked = header[1] & 0x80 != 0;
                    let mut len = (header[1] & 0x7f) as usize;
                    if len == 126 {
                        let ext = read_exact(&mut stream, 2, "dial frame len", "raw-dial");
                        len = u16::from_be_bytes([ext[0], ext[1]]) as usize;
                    } else if len == 127 {
                        let ext = read_exact(&mut stream, 8, "dial frame len", "raw-dial");
                        len = u64::from_be_bytes([
                            ext[0], ext[1], ext[2], ext[3], ext[4], ext[5], ext[6], ext[7],
                        ]) as usize;
                    }
                    let mask = if masked {
                        read_exact(&mut stream, 4, "dial mask", "raw-dial")
                    } else {
                        vec![0; 4]
                    };
                    let mut body = read_exact(&mut stream, len, "dial frame body", "raw-dial");
                    if masked {
                        for (index, byte) in body.iter_mut().enumerate() {
                            *byte ^= mask[index % 4];
                        }
                    }
                    if opcode == 0x8 {
                        return;
                    }
                    if opcode == 0x1 && body == b"ready" {
                        break;
                    }
                }
                stream.write_all(&frame).expect("server close write");
            } else {
                let mut combined = response.into_bytes();
                combined.extend_from_slice(&frame);
                stream
                    .write_all(&combined)
                    .expect("101 + server close write");
            }
            stream.set_read_timeout(Some(linger)).expect("echo timeout");
            let mut got = Vec::new();
            loop {
                match stream.read(&mut buf) {
                    Ok(0) => {
                        *eof_sink.lock().unwrap() = true;
                        break;
                    }
                    Ok(n) => got.extend_from_slice(&buf[..n]),
                    Err(error)
                        if matches!(
                            error.kind(),
                            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                        ) =>
                    {
                        break;
                    }
                    Err(_) => break,
                }
            }
            *sink.lock().unwrap() = got;
        });
        Self {
            ws_url: format!("ws://127.0.0.1:{port}/"),
            http_url: format!("http://127.0.0.1:{port}/"),
            received,
            saw_eof,
            handle: Some(handle),
        }
    }

    fn saw_eof(&self) -> bool {
        *self.saw_eof.lock().unwrap()
    }

    fn finish(&mut self) -> Vec<u8> {
        if let Some(handle) = self.handle.take() {
            handle.join().expect("raw dial server joins");
        }
        self.received.lock().unwrap().clone()
    }

    fn close_payloads(&mut self) -> Vec<Vec<u8>> {
        let raw = self.finish();
        let mut frames = Vec::new();
        let mut index = 0usize;
        while index + 2 <= raw.len() {
            let opcode = raw[index] & 0x0f;
            let masked = raw[index + 1] & 0x80 != 0;
            let mut len = (raw[index + 1] & 0x7f) as usize;
            index += 2;
            if len == 126 {
                if index + 2 > raw.len() {
                    break;
                }
                len = u16::from_be_bytes([raw[index], raw[index + 1]]) as usize;
                index += 2;
            } else if len == 127 {
                if index + 8 > raw.len() {
                    break;
                }
                let mut size = [0u8; 8];
                size.copy_from_slice(&raw[index..index + 8]);
                len = u64::from_be_bytes(size) as usize;
                index += 8;
            }
            let mask = if masked {
                if index + 4 > raw.len() {
                    break;
                }
                let mask = [raw[index], raw[index + 1], raw[index + 2], raw[index + 3]];
                index += 4;
                mask
            } else {
                [0, 0, 0, 0]
            };
            if index + len > raw.len() {
                break;
            }
            let mut body = raw[index..index + len].to_vec();
            index += len;
            if masked {
                for (offset, byte) in body.iter_mut().enumerate() {
                    *byte ^= mask[offset % 4];
                }
            }
            if opcode == 0x8 {
                frames.push(body);
            }
        }
        frames
    }

    fn close_frames(&mut self) -> Vec<(u16, String)> {
        self.close_payloads()
            .into_iter()
            .filter(|body| body.len() >= 2)
            .map(|body| {
                (
                    u16::from_be_bytes([body[0], body[1]]),
                    String::from_utf8_lossy(&body[2..]).to_string(),
                )
            })
            .collect()
    }
}

struct RawDialFleet {
    http_url: String,
    saw_eofs: Arc<Mutex<Vec<bool>>>,
    handle: Option<thread::JoinHandle<()>>,
}

impl RawDialFleet {
    fn start(count: usize, close_code: u16, close_reason: &str, linger: Duration) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind raw dial fleet");
        let port = listener.local_addr().expect("fleet addr").port();
        let saw_eofs = Arc::new(Mutex::new(vec![false; count]));
        let eof_sink = saw_eofs.clone();
        let close_reason = close_reason.to_string();
        let handle = thread::spawn(move || {
            let mut workers = Vec::with_capacity(count);
            for index in 0..count {
                let (mut stream, _) = listener.accept().expect("accept fleet dial");
                let eof_sink = eof_sink.clone();
                let close_reason = close_reason.clone();
                workers.push(thread::spawn(move || {
                    stream
                        .set_read_timeout(Some(Duration::from_secs(5)))
                        .expect("fleet handshake timeout");
                    let mut head = Vec::new();
                    let mut buf = [0u8; 1024];
                    while !head.windows(4).any(|window| window == b"\r\n\r\n") {
                        let read = stream.read(&mut buf).expect("fleet read handshake");
                        if read == 0 {
                            return;
                        }
                        head.extend_from_slice(&buf[..read]);
                    }
                    let head = String::from_utf8_lossy(&head);
                    let key = head
                        .lines()
                        .find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            name.eq_ignore_ascii_case("sec-websocket-key")
                                .then(|| value.trim().to_string())
                        })
                        .unwrap_or_default();
                    let mut hasher = Sha1::new();
                    hasher.update(key.as_bytes());
                    hasher.update(b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11");
                    let accept =
                        base64::engine::general_purpose::STANDARD.encode(hasher.finalize());
                    let response = format!(
                        "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n\
                         Connection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
                    );
                    stream
                        .write_all(response.as_bytes())
                        .expect("fleet 101 write");
                    loop {
                        let header = read_exact(&mut stream, 2, "fleet frame header", "fleet");
                        let opcode = header[0] & 0x0f;
                        let masked = header[1] & 0x80 != 0;
                        let mut len = (header[1] & 0x7f) as usize;
                        if len == 126 {
                            let ext = read_exact(&mut stream, 2, "fleet frame len", "fleet");
                            len = u16::from_be_bytes([ext[0], ext[1]]) as usize;
                        } else if len == 127 {
                            let ext = read_exact(&mut stream, 8, "fleet frame len", "fleet");
                            len = u64::from_be_bytes([
                                ext[0], ext[1], ext[2], ext[3], ext[4], ext[5], ext[6], ext[7],
                            ]) as usize;
                        }
                        let mask = if masked {
                            let raw = read_exact(&mut stream, 4, "fleet mask", "fleet");
                            [raw[0], raw[1], raw[2], raw[3]]
                        } else {
                            [0, 0, 0, 0]
                        };
                        let mut body = read_exact(&mut stream, len, "fleet frame body", "fleet");
                        if masked {
                            for (offset, byte) in body.iter_mut().enumerate() {
                                *byte ^= mask[offset % 4];
                            }
                        }
                        if opcode == 0x8 {
                            return;
                        }
                        if opcode == 0x1 && body == b"ready" {
                            break;
                        }
                    }
                    let mut payload = close_code.to_be_bytes().to_vec();
                    payload.extend_from_slice(close_reason.as_bytes());
                    let mut frame = vec![0x88, payload.len() as u8];
                    frame.extend_from_slice(&payload);
                    stream.write_all(&frame).expect("fleet close write");
                    stream
                        .set_read_timeout(Some(linger))
                        .expect("fleet echo timeout");
                    let mut buf = [0u8; 1024];
                    loop {
                        match stream.read(&mut buf) {
                            Ok(0) => {
                                eof_sink.lock().unwrap()[index] = true;
                                break;
                            }
                            Ok(_) => {}
                            Err(error)
                                if matches!(
                                    error.kind(),
                                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                                ) =>
                            {
                                break;
                            }
                            Err(_) => break,
                        }
                    }
                }));
            }
            for worker in workers {
                let _ = worker.join();
            }
        });
        Self {
            http_url: format!("http://127.0.0.1:{port}/"),
            saw_eofs,
            handle: Some(handle),
        }
    }

    fn all_eof(&self) -> bool {
        let eofs = self.saw_eofs.lock().unwrap();
        !eofs.is_empty() && eofs.iter().all(|saw| *saw)
    }

    fn finish(&mut self) {
        if let Some(handle) = self.handle.take() {
            handle.join().expect("raw dial fleet joins");
        }
    }
}

#[test]
fn regular_do_manual_close_waits_for_async_reply_or_transport() {
    let fixture = fixture_dir();
    let project = fixture_tempdir("cello-ws-do-close-");
    copy_dir(&fixture, project.path());
    let node = TestNode::boot(project.path());

    // The DO close handler awaits 600 ms and then calls close(1003, "after").
    // The peer's close must keep the socket open so that delayed frame reaches
    // the wire, then the connection ends.
    let mut stream = ws_connect(&node.public, "/sock/close-delay?name=delay");
    send_client_frame(&mut stream, 0x8, &[0x03, 0xe9, b'r', b'e', b'm']);
    let frame = read_server_frame(&mut stream, "delay");
    assert_eq!(close_code(&frame), (1003, "after".to_string()));
    let mut byte = [0u8; 1];
    assert_eq!(stream.read(&mut byte).expect("EOF after reply"), 0);
    let log = await_sock_log(&node.public, "delay");
    assert!(
        log.iter().any(|row| row["event"] == "close-called"),
        "delayed close() ran: {log:?}"
    );

    // A manual close handler that never replies must hold the connection open
    // rather than closing TCP immediately.
    let mut hold = ws_connect(&node.public, "/sock/hold?name=hold");
    send_client_frame(&mut hold, 0x8, &[0x03, 0xe8]);
    hold.set_read_timeout(Some(Duration::from_millis(500)))
        .expect("short timeout");
    let read = hold.read(&mut byte);
    assert!(
        matches!(
            &read,
            Err(error)
                if error.kind() == std::io::ErrorKind::WouldBlock
                    || error.kind() == std::io::ErrorKind::TimedOut
        ),
        "manual no-reply close must keep the socket open, got {read:?}"
    );
    assert!(
        !await_sock_log(&node.public, "hold").is_empty(),
        "handler observed the peer close"
    );
}

#[test]
fn bare_disconnect_dispatches_close_before_marking_incoming_closed() {
    let fixture = fixture_dir();
    let project = fixture_tempdir("cello-ws-do-state-");
    copy_dir(&fixture, project.path());
    let node = TestNode::boot(project.path());

    // No local close: workerd dispatches the close event while OPEN.
    let mut dropped = ws_connect(&node.public, "/sock/drop-state?name=drop");
    send_client_frame(&mut dropped, 0x1, b"hi");
    let _ = dropped.shutdown(Shutdown::Both);
    drop(dropped);
    let log = await_sock_log(&node.public, "drop");
    assert_eq!(log[0]["event"], "close", "{log:?}");
    assert_eq!(
        log[0]["state"], 1,
        "bare disconnect handler sees OPEN: {log:?}"
    );

    // After a local close the handler sees CLOSING (2), not CLOSED (3).
    let mut local = ws_connect(&node.public, "/sock/drop-state?name=local&local=1");
    send_client_frame(&mut local, 0x1, b"hi");
    let frame = read_server_frame(&mut local, "local");
    assert_eq!(close_code(&frame), (1000, "local".to_string()));
    let _ = local.shutdown(Shutdown::Both);
    drop(local);
    let log = await_sock_log(&node.public, "local");
    assert_eq!(log[0]["event"], "close", "{log:?}");
    assert_eq!(
        log[0]["state"], 2,
        "bare disconnect after local close sees CLOSING: {log:?}"
    );
}

#[test]
fn outbound_dials_respect_manual_reply_policy() {
    let fixture = fixture_dir();
    let project = fixture_tempdir("cello-ws-do-dial-");
    copy_dir(&fixture, project.path());
    let node = TestNode::boot(project.path());

    for (mode, is_fetch) in [("new", false), ("fetch", true)] {
        let mut server = RawDialServer::start();
        let target = if is_fetch {
            server.http_url.clone()
        } else {
            server.ws_url.clone()
        };
        let target = target.replace(':', "%3A").replace('/', "%2F");
        let path = format!("/sock/dial?name=dial-{mode}&mode={mode}&target={target}");
        let (status, body) =
            get(&node.public, &path).unwrap_or_else(|error| panic!("GET {path}: {error}"));
        assert_eq!(status, 200, "{mode}: {body}");
        assert!(!body.contains("dial-error"), "{mode}: dial failed: {body}");
        let echoed = server.close_frames();
        assert!(
            echoed.is_empty(),
            "{mode}: manual/allowHalfOpen outbound echoed Close: {echoed:?}"
        );
        let log = await_sock_log(&node.public, &format!("dial-{mode}"));
        assert_eq!(log[0]["event"], "close", "{mode}: {log:?}");
    }
}

#[test]
fn outbound_fetch_dial_allow_half_open_does_not_auto_echo_default_compat() {
    let fixture = fixture_dir();
    let project = fixture_tempdir("cello-ws-do-dial-default-");
    copy_dir(&fixture, project.path());
    let wrangler = std::fs::read_to_string(project.path().join("wrangler.json"))
        .expect("read fixture wrangler");
    let wrangler = wrangler.replace(
        "  \"compatibility_flags\": [\"web_socket_manual_reply_to_close\"],\n",
        "",
    );
    std::fs::write(project.path().join("wrangler.json"), wrangler).expect("write wrangler");
    let node = TestNode::boot(project.path());

    let mut server = RawDialServer::start_with(false);
    let target = server.http_url.replace(':', "%3A").replace('/', "%2F");
    let path = format!("/sock/dial?name=dial-default&mode=fetch&target={target}");
    let (status, body) =
        get(&node.public, &path).unwrap_or_else(|error| panic!("GET {path}: {error}"));
    assert_eq!(status, 200, "default compat: {body}");
    assert!(
        !body.contains("dial-error"),
        "default compat dial failed: {body}"
    );
    let echoed = server.close_frames();
    assert!(
        echoed.is_empty(),
        "default-compat allowHalfOpen fetch dial echoed Close: {echoed:?}"
    );
    let log = await_sock_log(&node.public, "dial-default");
    assert_eq!(log[0]["event"], "close", "{log:?}");
}

#[test]
fn worker_manual_close_reply_survives_async_handler() {
    let fixture = fixture_dir();
    let project = fixture_tempdir("cello-ws-worker-delay-");
    copy_dir(&fixture, project.path());
    let node = TestNode::boot(project.path());

    let mut stream = ws_connect(&node.public, "/worker-manual-close?name=worker-delay");
    stream
        .set_read_timeout(Some(Duration::from_millis(2300)))
        .expect("handler deadline");
    send_client_frame(&mut stream, 0x8, &[0x03, 0xe8, b'p', b'e', b'e', b'r']);
    let frame = read_server_frame(&mut stream, "worker-delay");
    assert_eq!(close_code(&frame), (1003, "delayed-reply".to_string()));
    let log = await_events(&node.public, "worker-delay");
    assert!(
        log.iter().any(|row| row["event"] == "close-called"),
        "async close continuation did not run: {log:?}"
    );
}

#[test]
fn worker_fetch_upgrade_dial_custom_close_survives_retirement() {
    let fixture = fixture_dir();
    let project = fixture_tempdir("cello-ws-worker-dial-");
    copy_dir(&fixture, project.path());
    let node = TestNode::boot(project.path());

    let mut server = RawDialServer::start_with(false);
    let target = server.http_url.replace(':', "%3A").replace('/', "%2F");
    let path = format!("/worker-dial?name=worker-dial&target={target}");
    let (status, body) =
        get(&node.public, &path).unwrap_or_else(|error| panic!("GET {path}: {error}"));
    assert_eq!(status, 200, "{body}");
    assert!(!body.contains("error"), "dial failed: {body}");
    let log = events(&node.public, "worker-dial");
    let echoed = server.close_frames();
    assert_eq!(
        echoed,
        vec![(1003, "custom".to_string())],
        "custom close reply must survive request retirement (log={log:?})"
    );
}

#[test]
fn outbound_unanswered_socket_does_not_outlive_its_request() {
    let fixture = fixture_dir();
    let project = fixture_tempdir("cello-ws-worker-timer-");
    copy_dir(&fixture, project.path());
    let node = TestNode::boot_with_env(project.path(), &[("CELLO_BACKGROUND_BUDGET_S", "2")]);

    let mut server =
        RawDialServer::start_with_close(false, 1003, "remote", Duration::from_millis(2500));
    let target = server.http_url.replace(':', "%3A").replace('/', "%2F");
    let path = format!("/worker-dial-close-timer?name=worker-timer&delay=700&target={target}");
    let (status, body) =
        get(&node.public, &path).unwrap_or_else(|error| panic!("GET {path}: {error}"));
    assert_eq!(status, 200, "{body}");
    assert!(!body.contains("error"), "dial failed: {body}");

    let log = await_events(&node.public, "worker-timer");
    assert_eq!(log[0]["event"], "close", "{log:?}");
    // Workerd drops a request-owned outbound socket with the request; the
    // close listener's 700 ms timer must not outlive the answered request.
    std::thread::sleep(Duration::from_millis(950));
    let log = events(&node.public, "worker-timer");
    assert!(
        !log.iter().any(|row| row["event"] == "timer-fired"),
        "outbound close-handler timer outlived the request: {log:?}"
    );
    let _ = server.finish();
    assert!(
        server.saw_eof(),
        "unanswered outbound socket stayed connected after its request returned"
    );
}

#[test]
fn failed_constructor_dials_leave_no_terminal_state() {
    let fixture = fixture_dir();
    let project = fixture_tempdir("cello-ws-failed-dials-");
    copy_dir(&fixture, project.path());
    let node = TestNode::boot_with_env(project.path(), &[("CELLO_TEST_WAIT", "1")]);

    for (batch, n) in [(1, 32), (2, 32), (3, 32)] {
        let (status, body) = get(&node.public, &format!("/failed-dials?n={n}")).unwrap();
        assert_eq!(status, 200, "batch {batch}: {body}");
        let start = Instant::now();
        loop {
            let (status, body) = get(&node.public, "/ws-diagnostics").expect("diagnostics");
            assert_eq!(status, 200, "diagnostics: {body}");
            let counts: serde_json::Value = serde_json::from_str(&body).expect("diagnostics json");
            let dirty: Vec<(String, u64)> = counts
                .as_object()
                .expect("counts object")
                .iter()
                .filter_map(|(key, value)| {
                    let count = value.as_u64().unwrap_or(0);
                    (count != 0).then(|| (key.clone(), count))
                })
                .collect();
            if dirty.is_empty() {
                break;
            }
            assert!(
                start.elapsed() < Duration::from_secs(3),
                "batch {batch}: failed dials left registry state: {dirty:?}"
            );
            std::thread::sleep(Duration::from_millis(40));
        }
    }
}

#[test]
fn hibernatable_peer_close_releases_transport_on_cell_retirement() {
    let fixture = fixture_dir();
    let project = fixture_tempdir("cello-ws-hib-evict-");
    copy_dir(&fixture, project.path());
    let node = TestNode::boot_with_env(project.path(), &[("CELLO_TEST_WAIT", "1")]);

    let (status, body) = get(&node.public, "/sock/scope?name=hib50").expect("scope");
    assert_eq!(status, 200, "{body}");
    let scope: String = serde_json::from_str::<serde_json::Value>(&body).expect("scope json")
        ["scope"]
        .as_str()
        .expect("scope string")
        .to_string();

    let mut streams = Vec::with_capacity(50);
    for _ in 0..50 {
        let mut stream = ws_connect(&node.public, "/sock/hib?name=hib50");
        send_client_frame(&mut stream, 0x8, &[0x03, 0xe8]);
        streams.push(stream);
    }
    let start = Instant::now();
    loop {
        let rows = sock_log(&node.public, "hib50");
        if rows.len() >= 50 {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "only {} of 50 hibernatable close events ran",
            rows.len()
        );
        std::thread::sleep(Duration::from_millis(50));
    }

    let (status, response) = get(&node.internal, &format!("/evict/{scope}"))
        .unwrap_or_else(|error| panic!("evict {scope}: {error}"));
    assert_eq!(status, 200, "evict {scope}: {response}");

    for stream in streams.iter_mut() {
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .expect("read timeout");
        let mut byte = [0u8; 1];
        let read = stream.read(&mut byte);
        assert!(
            matches!(read, Ok(0)),
            "hibernatable socket stayed connected after DO eviction: {read:?}"
        );
    }
    let start = Instant::now();
    loop {
        let (status, body) = get(&node.public, "/ws-diagnostics").expect("diagnostics");
        assert_eq!(status, 200, "diagnostics: {body}");
        let counts: serde_json::Value = serde_json::from_str(&body).expect("diagnostics json");
        if counts
            .as_object()
            .is_some_and(|object| object.values().all(|value| value.as_u64() == Some(0)))
        {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "evicted hibernatable sockets left registry state: {body}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn pre_accept_peer_close_echoes_under_effective_policy() {
    // Default acceptance under the default auto-reply compatibility date.
    let fixture = fixture_dir();
    let default_project = fixture_tempdir("cello-ws-preaccept-default-");
    copy_dir(&fixture, default_project.path());
    let wrangler = std::fs::read_to_string(default_project.path().join("wrangler.json"))
        .expect("read fixture wrangler");
    let wrangler = wrangler.replace(
        "  \"compatibility_flags\": [\"web_socket_manual_reply_to_close\"],\n",
        "",
    );
    std::fs::write(default_project.path().join("wrangler.json"), wrangler).expect("write wrangler");
    let default_node = TestNode::boot(default_project.path());
    let mut server =
        RawDialServer::start_with_close(false, 4001, "pre-default", Duration::from_millis(800));
    let target = server.http_url.replace(':', "%3A").replace('/', "%2F");
    let path = format!("/worker-preaccept-auto?name=pre-default&target={target}");
    let (status, body) =
        get(&default_node.public, &path).unwrap_or_else(|error| panic!("GET {path}: {error}"));
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        server.close_frames(),
        vec![(4001, "pre-default".to_string())],
        "default accept did not echo the exact pre-accept Close"
    );
    drop(default_node);

    // Explicit allowHalfOpen:false under the manual-reply compatibility flag.
    let manual_project = fixture_tempdir("cello-ws-preaccept-explicit-");
    copy_dir(&fixture, manual_project.path());
    let node = TestNode::boot(manual_project.path());
    let mut server =
        RawDialServer::start_with_close(false, 4002, "pre-explicit", Duration::from_millis(800));
    let target = server.http_url.replace(':', "%3A").replace('/', "%2F");
    let path = format!("/worker-preaccept-auto?name=pre-explicit&half=false&target={target}");
    let (status, body) =
        get(&node.public, &path).unwrap_or_else(|error| panic!("GET {path}: {error}"));
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        server.close_frames(),
        vec![(4002, "pre-explicit".to_string())],
        "explicit allowHalfOpen:false did not echo the exact pre-accept Close"
    );
}

#[test]
fn tcp_half_close_still_receives_delayed_close_reply() {
    let fixture = fixture_dir();
    let project = fixture_tempdir("cello-ws-half-close-");
    copy_dir(&fixture, project.path());
    let node = TestNode::boot(project.path());

    let mut do_stream = ws_connect(&node.public, "/sock/close-delay?name=half-do");
    send_client_frame(&mut do_stream, 0x8, &[0x03, 0xe9, b'r', b'e', b'm']);
    do_stream
        .shutdown(Shutdown::Write)
        .expect("half-close DO client write");
    do_stream
        .set_read_timeout(Some(Duration::from_millis(2300)))
        .expect("DO reply deadline");
    let frame = read_server_frame(&mut do_stream, "half-do");
    assert_eq!(close_code(&frame), (1003, "after".to_string()));
    let log = await_sock_log(&node.public, "half-do");
    assert!(
        log.iter().any(|row| row["event"] == "close-called"),
        "delayed DO reply ran after client half-close: {log:?}"
    );

    let mut worker_stream = ws_connect(&node.public, "/worker-manual-close?name=half-worker");
    send_client_frame(
        &mut worker_stream,
        0x8,
        &[0x03, 0xe8, b'p', b'e', b'e', b'r'],
    );
    worker_stream
        .shutdown(Shutdown::Write)
        .expect("half-close Worker client write");
    worker_stream
        .set_read_timeout(Some(Duration::from_millis(2300)))
        .expect("Worker reply deadline");
    let frame = read_server_frame(&mut worker_stream, "half-worker");
    assert_eq!(close_code(&frame), (1003, "delayed-reply".to_string()));
    let log = await_events(&node.public, "half-worker");
    assert!(
        log.iter().any(|row| row["event"] == "close-called"),
        "delayed Worker reply ran after client half-close: {log:?}"
    );
}

#[test]
fn cell_owned_outbound_peer_close_releases_on_do_eviction() {
    let fixture = fixture_dir();
    let project = fixture_tempdir("cello-ws-cell-outbound-evict-");
    copy_dir(&fixture, project.path());
    let node = TestNode::boot_with_env(project.path(), &[("CELLO_TEST_WAIT", "1")]);

    let (status, body) = get(&node.public, "/sock/scope?name=dial-many").expect("scope");
    assert_eq!(status, 200, "{body}");
    let scope: String = serde_json::from_str::<serde_json::Value>(&body).expect("scope json")
        ["scope"]
        .as_str()
        .expect("scope string")
        .to_string();

    let mut fleet = RawDialFleet::start(20, 1003, "remote", Duration::from_secs(4));
    let target = fleet.http_url.replace(':', "%3A").replace('/', "%2F");
    let path = format!("/sock/dial-many?name=dial-many&n=20&target={target}");
    let (status, body) = http_get_timeout(&node.public, &path, Duration::from_secs(10))
        .unwrap_or_else(|error| panic!("GET {path}: {error}"));
    assert_eq!(status, 200, "dial-many failed: {body}");
    assert_eq!(body, "{\"accepted\":20}");
    let start = Instant::now();
    loop {
        if sock_log(&node.public, "dial-many").len() >= 20 {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "only {} of 20 cell-owned outbound close events ran",
            sock_log(&node.public, "dial-many").len()
        );
        thread::sleep(Duration::from_millis(30));
    }
    assert!(
        !fleet.all_eof(),
        "cell-owned outbound sockets closed before DO eviction"
    );

    let (status, response) = get(&node.internal, &format!("/evict/{scope}"))
        .unwrap_or_else(|error| panic!("evict {scope}: {error}"));
    assert_eq!(status, 200, "evict {scope}: {response}");

    let start = Instant::now();
    loop {
        if fleet.all_eof() {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "cell-owned outbound sockets stayed connected after DO eviction; diag={:?}",
            get(&node.public, "/ws-diagnostics")
        );
        thread::sleep(Duration::from_millis(50));
    }
    let start = Instant::now();
    loop {
        let (status, body) = get(&node.public, "/ws-diagnostics").expect("diagnostics");
        assert_eq!(status, 200, "diagnostics: {body}");
        let counts: serde_json::Value = serde_json::from_str(&body).expect("diagnostics json");
        if counts
            .as_object()
            .is_some_and(|object| object.values().all(|value| value.as_u64() == Some(0)))
        {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "evicted cell-owned outbound sockets left registry state: {body}"
        );
        thread::sleep(Duration::from_millis(50));
    }
    fleet.finish();
}

#[test]
fn peer_reset_after_close_cancels_holds_and_delayed_handlers() {
    let fixture = fixture_dir();
    let project = fixture_tempdir("cello-ws-reset-holds-");
    copy_dir(&fixture, project.path());
    let node = TestNode::boot_with_env(project.path(), &[("CELLO_TEST_WAIT", "1")]);

    const SOCKETS: usize = 30;
    let mut streams = Vec::with_capacity(SOCKETS);
    for index in 0..SOCKETS {
        let name = format!("reset-{index}");
        let mut stream = ws_connect(&node.public, &format!("/worker-reset-close?name={name}"));
        send_client_frame(&mut stream, 0x8, &[0x03, 0xe8, b'o', b'k']);
        let start = Instant::now();
        loop {
            if !events(&node.public, &name).is_empty() {
                break;
            }
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "{name}: close event never arrived"
            );
            thread::sleep(Duration::from_millis(20));
        }
        streams.push(stream);
    }
    for stream in streams {
        tcp_reset(stream);
    }

    // The close handler's 600 ms timer must be cancelled with the hold once
    // the reset is observed; no delayed continuation may run.
    thread::sleep(Duration::from_millis(950));
    for index in 0..SOCKETS {
        let name = format!("reset-{index}");
        let log = events(&node.public, &name);
        assert_eq!(
            log.len(),
            1,
            "{name}: delayed close handler ran after reset: {log:?}"
        );
    }

    let start = Instant::now();
    loop {
        let (status, body) = get(&node.public, "/ws-diagnostics").expect("diagnostics");
        assert_eq!(status, 200, "diagnostics: {body}");
        let counts: serde_json::Value = serde_json::from_str(&body).expect("diagnostics json");
        if counts
            .as_object()
            .is_some_and(|object| object.values().all(|value| value.as_u64() == Some(0)))
        {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "peer reset left registry state: {body}"
        );
        thread::sleep(Duration::from_millis(50));
    }

    // FIN then RST: a clean read EOF must not end the hold or stop watching
    // for a definitive transport failure on the same connection.
    const FIN_RESETS: usize = 10;
    let mut fin_streams = Vec::with_capacity(FIN_RESETS);
    for index in 0..FIN_RESETS {
        let name = format!("finreset-{index}");
        let mut stream = ws_connect(&node.public, &format!("/worker-reset-close?name={name}"));
        send_client_frame(&mut stream, 0x8, &[0x03, 0xe8, b'o', b'k']);
        let start = Instant::now();
        loop {
            if !events(&node.public, &name).is_empty() {
                break;
            }
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "{name}: close event never arrived"
            );
            thread::sleep(Duration::from_millis(20));
        }
        stream
            .shutdown(Shutdown::Write)
            .expect("half-close FIN write side");
        fin_streams.push(stream);
    }
    // Let the host observe the read EOF before each peer resets.
    thread::sleep(Duration::from_millis(150));
    for stream in fin_streams {
        tcp_reset(stream);
    }
    thread::sleep(Duration::from_millis(950));
    for index in 0..FIN_RESETS {
        let name = format!("finreset-{index}");
        let log = events(&node.public, &name);
        assert_eq!(
            log.len(),
            1,
            "{name}: delayed close handler ran after FIN then RST: {log:?}"
        );
    }
    let start = Instant::now();
    loop {
        let (status, body) = get(&node.public, "/ws-diagnostics").expect("diagnostics");
        assert_eq!(status, 200, "diagnostics: {body}");
        let counts: serde_json::Value = serde_json::from_str(&body).expect("diagnostics json");
        if counts
            .as_object()
            .is_some_and(|object| object.values().all(|value| value.as_u64() == Some(0)))
        {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "FIN then RST left registry state: {body}"
        );
        thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn empty_peer_close_replies_with_statusless_close_payload() {
    let fixture = fixture_dir();
    let project = fixture_tempdir("cello-ws-empty-close-");
    copy_dir(&fixture, project.path());
    let wrangler = std::fs::read_to_string(project.path().join("wrangler.json"))
        .expect("read fixture wrangler");
    let wrangler = wrangler.replace(
        "  \"compatibility_flags\": [\"web_socket_manual_reply_to_close\"],\n",
        "",
    );
    std::fs::write(project.path().join("wrangler.json"), wrangler).expect("write wrangler");
    let node = TestNode::boot(project.path());

    // A peer Close with no status arriving before accept reports 1005 in the
    // close event; the automatic reply must carry an empty Close payload, not
    // the forbidden 1005 status bytes.
    let mut server =
        RawDialServer::start_with_payload(false, Vec::new(), Duration::from_millis(400));
    let target = server.http_url.replace(':', "%3A").replace('/', "%2F");
    let path = format!("/worker-preaccept-empty?name=empty-pre&target={target}");
    let (status, body) =
        get(&node.public, &path).unwrap_or_else(|error| panic!("GET {path}: {error}"));
    assert_eq!(status, 200, "pre-accept empty close: {body}");
    assert!(!body.contains("error"), "pre-accept dial failed: {body}");
    assert_eq!(
        server.close_payloads(),
        vec![Vec::<u8>::new()],
        "empty pre-accept Close reply must have no status payload"
    );
    let log = await_events(&node.public, "empty-pre");
    assert_eq!(log[0]["event"], "close", "{log:?}");
    assert_eq!(
        log[0]["code"], 1005,
        "event reports statusless 1005: {log:?}"
    );
    assert_eq!(log[0]["reason"], "", "statusless close reason: {log:?}");

    // The host pump's auto-echo of a peer Close with no status is statusless
    // as well.
    let mut stream = ws_connect(&node.public, "/peer-drop?name=empty-echo");
    send_client_frame(&mut stream, 0x8, &[]);
    let frame = read_server_frame(&mut stream, "empty-echo");
    assert_eq!(frame.0, 0x8, "expected a Close frame");
    assert!(
        frame.1.is_empty(),
        "auto reply put a status on an empty Close: {:?}",
        frame.1
    );
    drop(stream);
}

#[test]
fn gated_pair_flood_completes_without_payload_conversion() {
    let fixture = fixture_dir();
    let project = fixture_tempdir("cello-ws-do-flood-");
    copy_dir(&fixture, project.path());
    let node = TestNode::boot(project.path());

    let start = Instant::now();
    let (status, body) = http_get_timeout(
        &node.public,
        "/sock/flood?name=flood",
        Duration::from_secs(4),
    )
    .unwrap_or_else(|error| panic!("gated 1024 x 1 MiB pair flood timed out: {error}"));
    assert_eq!(status, 200, "flood: {body}");
    assert_eq!(body, "{\"sent\":1024}");
    assert!(
        start.elapsed() < Duration::from_secs(4),
        "pair flood took {:?}, close to the baseline timeout",
        start.elapsed()
    );
}
