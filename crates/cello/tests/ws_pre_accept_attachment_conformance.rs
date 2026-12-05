// Copyright 2026 Deno Land Inc. Apache-2.0 license.
//
// Modified by Ryuz Corp (Cello): pre-accept WebSocket serializeAttachment()
// persistence across deploy reload (#335, upstream denoland/celld#329).

// A black-box runner, not node code: it boots the binary, copies fixtures,
// and speaks raw WebSocket framing over TCP with wall-clock deadlines.
#![allow(clippy::disallowed_methods)]

//! Cello #335 / upstream denoland/celld#329: calling `serializeAttachment()`
//! on the server end of a `WebSocketPair` *before* `ctx.acceptWebSocket()`
//! used to store the value only in JS because `op_ws_attachment_set` was a
//! no-op before `op_ws_accept` created the registry entry. Adopting a new
//! deployment (`POST /reload`) then rebuilt the socket with `attachment: None`
//! so `deserializeAttachment()` returned `undefined`.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const TOKEN: &str = "pre-accept-ws-token";

fn fixture_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/ws-pre-accept-attachment")
        .canonicalize()
        .expect("fixture exists")
}

mod common;
use common::{announced, cello_command, forward_announce};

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

fn copy_dir(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).expect("create fixture dir");
    for file in ["wrangler.json", "worker.js"] {
        std::fs::copy(src.join(file), dst.join(file)).expect("copy fixture");
    }
}

struct TestNode {
    child: Child,
    public: String,
    internal: String,
}

impl TestNode {
    fn boot(app_project: &Path) -> Self {
        let mut child = cello_command(
            app_project,
            [("NO_COLOR", "1"), ("CELLO_OPERATOR_TOKEN", TOKEN)],
        )
        .arg("dev")
        .arg(app_project)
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
            internal: String::new(),
        };
        let addrs = poll_until("boot", Duration::from_secs(120), || {
            if let Some(status) = node.child.try_wait().expect("poll child") {
                panic!(
                    "cello dev exited during boot: {status}: {}",
                    announced_lines.lock().expect("announce lock").join("\n")
                );
            }
            let public = announced(&announced_lines, "cello listening on ")?;
            if !probe(&public, "/health") {
                return None;
            }
            let internal = announced(&announced_lines, "cello internal listening on ")?;
            Some(format!("{public}\n{internal}"))
        });
        let mut addrs = addrs.splitn(2, '\n');
        node.public = addrs.next().expect("public addr").to_string();
        node.internal = addrs.next().expect("internal addr").to_string();
        node
    }
}

impl Drop for TestNode {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn http_request(
    addr: &str,
    method: &str,
    path: &str,
    headers: &[(&str, String)],
) -> Result<(u16, String), String> {
    let mut stream = TcpStream::connect(addr).map_err(|error| format!("connect: {error}"))?;
    stream
        .set_read_timeout(Some(Duration::from_secs(60)))
        .map_err(|error| format!("timeout: {error}"))?;
    let mut wire = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Length: 0\r\n"
    );
    for (k, v) in headers {
        wire.push_str(&format!("{k}: {v}\r\n"));
    }
    wire.push_str("\r\n");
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
    matches!(http_request(addr, "GET", path, &[]), Ok((200, _)))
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

struct WsClient {
    stream: TcpStream,
    path: String,
}

impl WsClient {
    fn connect(addr: &str, path: &str) -> Self {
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
        Self {
            stream,
            path: path.to_string(),
        }
    }

    fn send_and_recv_text(&mut self, msg: &str) -> String {
        let mask = [0x11u8, 0x22, 0x33, 0x44];
        let payload = msg.as_bytes();
        assert!(payload.len() < 126);
        let mut frame = vec![0x81u8, 0x80 | payload.len() as u8];
        frame.extend_from_slice(&mask);
        frame.extend(payload.iter().enumerate().map(|(i, b)| b ^ mask[i % 4]));
        self.stream.write_all(&frame).expect("write frame");
        let hdr = read_exact(&mut self.stream, 2, "frame header", &self.path);
        let opcode = hdr[0] & 0x0f;
        assert_eq!(opcode, 0x1, "{}: expected text frame", self.path);
        let mut len = (hdr[1] & 0x7f) as usize;
        if len == 126 {
            let ext = read_exact(&mut self.stream, 2, "frame length", &self.path);
            len = u16::from_be_bytes([ext[0], ext[1]]) as usize;
        }
        assert_eq!(
            hdr[1] & 0x80,
            0,
            "{}: server frame must not be masked",
            self.path
        );
        let body = read_exact(&mut self.stream, len, "frame body", &self.path);
        String::from_utf8(body).expect("text frame utf8")
    }
}

#[test]
fn pre_accept_serialize_attachment_survives_deploy_reload() {
    let fixture = fixture_dir();
    let project = fixture_tempdir("cello-ws-pre-accept-");
    copy_dir(&fixture, project.path());
    let node = TestNode::boot(project.path());

    let cases: &[(&str, &str)] = &[
        ("/before", r#"{"kind":"object","value":{"order":"before"}}"#),
        ("/after", r#"{"kind":"object","value":{"order":"after"}}"#),
        ("/overwrite", r#"{"kind":"object","value":{"step":2}}"#),
        ("/null", r#"{"kind":"object","value":null}"#),
        ("/date", r#"{"kind":"date","ms":1700000000000}"#),
        (
            "/before-then-after",
            r#"{"kind":"object","value":{"phase":"after"}}"#,
        ),
    ];

    let mut clients: Vec<(WsClient, &str)> = cases
        .iter()
        .map(|(path, expected)| (WsClient::connect(&node.public, path), *expected))
        .collect();
    // Mutating the JS object after serializeAttachment() before acceptWebSocket()
    // must still persist the serialized snapshot across reload.
    let mut mutated = WsClient::connect(&node.public, "/mutated");

    for (client, expected) in &mut clients {
        let reply = client.send_and_recv_text("ping-before");
        assert_eq!(
            reply, *expected,
            "{} before reload: got {reply}",
            client.path
        );
    }
    let _ = mutated.send_and_recv_text("ping-before");

    // Force an in-place deployment adoption (rebuilds the DO isolate from
    // host WebSocket registry rows).
    let (status, body) = http_request(
        &node.internal,
        "POST",
        "/reload",
        &[("Authorization", format!("Bearer {TOKEN}"))],
    )
    .expect("POST /reload");
    assert_eq!(status, 200, "POST /reload failed: {body}");
    assert!(
        body.contains("\"adopted\""),
        "POST /reload must adopt a new generation: {body}"
    );

    for (client, expected) in &mut clients {
        let reply = client.send_and_recv_text("ping-after");
        assert_eq!(
            reply, *expected,
            "{} after reload: attachment must survive deploy adoption",
            client.path
        );
    }
    let mutated_after = mutated.send_and_recv_text("ping-after");
    assert_eq!(
        mutated_after,
        r#"{"kind":"object","value":{"order":"snapshot"}}"#,
        "/mutated after reload: persisted attachment must reflect the serialized snapshot"
    );
}
