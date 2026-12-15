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

use std::io::{Read, Write};
use std::net::{Shutdown, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

fn fixture_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/ws-close")
        .canonicalize()
        .expect("fixture exists")
}

mod common;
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
}

impl TestNode {
    fn boot(app_project: &Path) -> Self {
        let mut child = cello_command(app_project, [("NO_COLOR", "1")])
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
