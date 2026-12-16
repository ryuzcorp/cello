// Copyright 2026 Deno Land Inc. Apache-2.0 license.
//
// Modified by Ryuz Corp (Cello): outbound streaming-upload conformance (#320).
// Apache-2.0.

// A black-box runner, not node code: it boots the binary, copies the
// fixture, and reads TCP with wall-clock deadlines, so the execution
// boundary's injected clock/filesystem/async rules do not apply to it.
#![allow(clippy::disallowed_methods)]

//! Conformance for outbound `fetch()` streaming request bodies (#320):
//!
//! - a fetch `Response.body` passed as the next fetch's body uploads without
//!   buffering: with a 32 MiB source and a sink that waits 2 s before reading
//!   over a small-`SO_RCVBUF` socket, the sink's first byte arrives before
//!   the source finishes, while the buffered control (drained to memory
//!   first) shows the reverse;
//! - a multipart-framed JavaScript stream uploads through a
//!   `FixedLengthStream` with exactly that length on the wire;
//! - aborting mid-upload rejects with the abort reason and cancels the
//!   producer.
//!
//! The origin is raw TCP in the test process: the source marks completion in
//! shared state the sink observes, so streaming is a transcript boolean, not
//! wall time. One `cello dev` boots the app fixture per test; the origin
//! port is baked into the worker at copy time. There are no fixed sleeps on
//! the assertions' side: the abort route polls the sink's byte counter, and
//! every wait polls an observable condition with a deadline.

use super::common;
use common::{announced, cello_command, forward_announce};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::fd::{AsFd, AsRawFd};
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// The reporter's shape (upstream denoland/celld#324): 32 MiB bodies, so a
/// runtime that buffers must hold the whole body while a streaming one holds
/// only its socket buffers.
const BODY_BYTES: u64 = 32 * 1024 * 1024;
/// Small enough that the paused sink's unread 32 MiB cannot hide in kernel
/// buffers: the sender blocks until the sink reads, whatever the machine's
/// default socket buffers hold. (The kernel doubles the value.)
const SINK_RCVBUF: libc::c_int = 4096;
const CHUNK_BYTES: usize = 65536;

fn fixture_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/fetch-streaming-upload")
        .canonicalize()
        .expect("fixture exists")
}

fn copy_dir(src: &Path, dst: &Path, origin_port: u16) {
    std::fs::create_dir_all(dst).expect("create fixture dir");
    std::fs::copy(src.join("wrangler.json"), dst.join("wrangler.json"))
        .expect("copy wrangler.json");
    let worker = std::fs::read_to_string(src.join("worker.js")).expect("read worker.js");
    std::fs::write(
        dst.join("worker.js"),
        worker.replace("__ORIGIN_PORT__", &origin_port.to_string()),
    )
    .expect("write worker.js");
}

/// Tempdir for one fixture copy: `/dev/shm` when usable, else the default
/// tempdir, as the other conformance suites do.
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

/// A booted `cello dev` and its address. Kills the child on drop, so a
/// failing assertion cannot leak a server onto its port.
struct TestNode {
    child: Child,
    public: String,
    _origin_guard: Option<OriginGuard>,
}

/// Reaps the origin thread when the test ends (including on panic): the
/// detached listener would otherwise stay open until the test binary exits.
struct OriginGuard {
    shutdown: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl Drop for OriginGuard {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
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
            _origin_guard: None,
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
    request(addr, path, Duration::from_secs(180))
}

fn request(addr: &str, path: &str, timeout: Duration) -> Result<(u16, String), String> {
    let mut stream = TcpStream::connect(addr).map_err(|error| format!("connect: {error}"))?;
    stream
        .set_read_timeout(Some(timeout))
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
    let status: u16 = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse().ok())
        .ok_or_else(|| format!("no status in {head:?}"))?;
    Ok((status, body.to_string()))
}

fn probe(addr: &str, path: &str) -> bool {
    matches!(request(addr, path, Duration::from_secs(30)), Ok((200, _)))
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

/// What the origin shares between its source and sink connections: the sink
/// observes the source's completion through this flag, so streaming is a
/// transcript boolean instead of a timing measurement.
#[derive(Default)]
struct OriginState {
    source_done: bool,
    received: u64,
    received_before_source_done: u64,
    source_done_at_first_read: Option<bool>,
    /// Whether the last POST /sink body's framing completed: the declared
    /// bytes all read, or the chunked terminal chunk seen. An aborted
    /// upload leaves this false, so it can never pass as a short body.
    last_complete: Option<bool>,
    /// Whether the last POST /sink sent bytes past its declared
    /// Content-Length, caught by a bounded one-read probe after the
    /// declared body.
    overrun: bool,
}

fn query_param(path: &str, name: &str) -> Option<String> {
    let query = path.split_once('?')?.1;
    query.split('&').find_map(|pair| {
        let (key, value) = pair.split_once('=')?;
        (key == name).then(|| value.to_string())
    })
}

fn read_head(stream: &mut TcpStream) -> Vec<u8> {
    let mut head = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        stream.read_exact(&mut byte).expect("read request head");
        head.push(byte[0]);
        if head.ends_with(b"\r\n\r\n") {
            return head;
        }
        assert!(head.len() < 65536, "request head too long");
    }
}

fn head_value(head: &[u8], name: &str) -> Option<String> {
    let head = String::from_utf8_lossy(head);
    head.lines().skip(1).find_map(|line| {
        let (key, value) = line.split_once(':')?;
        key.trim()
            .eq_ignore_ascii_case(name)
            .then(|| value.trim().to_string())
    })
}

/// Strict incremental `Transfer-Encoding: chunked` reader. Counts decoded
/// payload bytes and reports whether the terminal chunk arrived, so a
/// truncated framing (an aborted upload) cannot pass as a short body.
fn read_chunked(stream: &mut TcpStream, state: &Mutex<OriginState>) -> (u64, bool) {
    fn line(stream: &mut TcpStream) -> Option<Vec<u8>> {
        let mut out = Vec::new();
        let mut byte = [0u8; 1];
        loop {
            if stream.read_exact(&mut byte).is_err() {
                return None;
            }
            out.push(byte[0]);
            if out.ends_with(b"\r\n") {
                out.truncate(out.len() - 2);
                return Some(out);
            }
            assert!(out.len() < 1024, "chunk line too long");
        }
    }
    let mut total = 0u64;
    loop {
        let size_line = match line(stream) {
            Some(size_line) => size_line,
            None => return (total, false),
        };
        let size_text = String::from_utf8_lossy(&size_line);
        let size = usize::from_str_radix(size_text.split(';').next().unwrap_or("").trim(), 16)
            .unwrap_or_else(|_| panic!("bad chunk size: {size_text:?}"));
        if size == 0 {
            return (total, true);
        }
        let mut remaining = size;
        let mut buf = [0u8; 8192];
        while remaining > 0 {
            let n = buf.len().min(remaining);
            if stream.read_exact(&mut buf[..n]).is_err() {
                return (total, false);
            }
            note_bytes(state, n as u64);
            total += n as u64;
            remaining -= n;
        }
        let mut crlf = [0u8; 2];
        if stream.read_exact(&mut crlf).is_err() {
            return (total, false);
        }
    }
}

/// Record freshly read sink bytes, tracking whether the source was still
/// running when the sink's first byte arrived.
fn note_bytes(state: &Mutex<OriginState>, n: u64) {
    let mut state = state.lock().expect("origin state");
    if state.source_done_at_first_read.is_none() {
        state.source_done_at_first_read = Some(state.source_done);
    }
    state.received += n;
    if !state.source_done {
        state.received_before_source_done = state.received;
    }
}

fn serve_connection(mut stream: TcpStream, state: Arc<Mutex<OriginState>>) {
    let head = read_head(&mut stream);
    let head_text = String::from_utf8_lossy(&head).into_owned();
    let request_line = head_text.lines().next().unwrap_or("").to_string();
    let mut words = request_line.split_whitespace();
    let method = words.next().unwrap_or("");
    let path = words.next().unwrap_or("/").to_string();
    let is_get = method.eq_ignore_ascii_case("GET");
    let is_post = method.eq_ignore_ascii_case("POST");
    if is_get && path.starts_with("/source") {
        let total: u64 = query_param(&path, "bytes")
            .and_then(|value| value.parse().ok())
            .unwrap_or(BODY_BYTES);
        {
            let mut state = state.lock().expect("origin state");
            state.source_done = false;
        }
        let _ = stream.write_all(
            format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nContent-Length: {total}\r\nConnection: close\r\n\r\n"
            )
            .as_bytes(),
        );
        let chunk = [0x61u8; CHUNK_BYTES];
        let mut sent = 0u64;
        while sent < total {
            let n = (total - sent).min(CHUNK_BYTES as u64) as usize;
            if stream.write_all(&chunk[..n]).is_err() {
                return;
            }
            sent += n as u64;
        }
        let _ = stream.flush();
        state.lock().expect("origin state").source_done = true;
    } else if is_get && path.starts_with("/lying-source") {
        // A source whose Content-Length lies: `declared` travels on the wire
        // while `bytes` are sent, then the connection closes. Raw TCP has no
        // layer validating the framing, so both directions of the lie go out
        // exactly as declared.
        let declared: u64 = query_param(&path, "declared")
            .and_then(|value| value.parse().ok())
            .unwrap_or(100);
        let total: u64 = query_param(&path, "bytes")
            .and_then(|value| value.parse().ok())
            .unwrap_or(50);
        let _ = stream.write_all(
            format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nContent-Length: {declared}\r\nConnection: close\r\n\r\n"
            )
            .as_bytes(),
        );
        let chunk = [0x61u8; CHUNK_BYTES];
        let mut sent = 0u64;
        while sent < total {
            let n = (total - sent).min(CHUNK_BYTES as u64) as usize;
            if stream.write_all(&chunk[..n]).is_err() {
                return;
            }
            sent += n as u64;
        }
        let _ = stream.flush();
    } else if path.split('?').next() == Some("/sink") && (is_post || is_get) {
        // The worker always POSTs; a GET with no body still answers the
        // counters (never used by the fixture, only by hand probes).
        let pause = query_param(&path, "pause")
            .and_then(|value| value.parse().ok())
            .unwrap_or(0u64);
        let content_length: Option<u64> =
            head_value(&head, "content-length").and_then(|value| value.parse().ok());
        let transfer_encoding = head_value(&head, "transfer-encoding");
        // The pause runs before a single body byte is read: a runtime that
        // streams holds its producer back, so the first byte arrives with the
        std::thread::sleep(Duration::from_millis(pause));
        if is_post {
            // Reset per upload: the transcript reports this body's framing.
            state.lock().expect("origin state").overrun = false;
            let mut complete = false;
            if let Some(length) = content_length {
                let mut remaining = length;
                let mut buf = [0u8; 8192];
                while remaining > 0 {
                    let n = (buf.len() as u64).min(remaining) as usize;
                    match stream.read(&mut buf[..n]) {
                        Ok(0) => break,
                        Ok(n) => {
                            note_bytes(&state, n as u64);
                            remaining -= n as u64;
                        }
                        Err(_) => break,
                    }
                }
                complete = remaining == 0;
                if complete {
                    // Bounded wire probe: a correct sender has nothing more
                    // to say once the declared bytes are read, so any
                    // further byte is past the advertised length. The sink
                    // stops at Content-Length, so without this an overrun
                    // produces the same transcript as an exact send.
                    stream
                        .set_read_timeout(Some(Duration::from_millis(300)))
                        .expect("probe timeout");
                    let mut probe = [0u8; 1024];
                    if let Ok(n) = stream.read(&mut probe) {
                        if n > 0 {
                            state.lock().expect("origin state").overrun = true;
                        }
                    }
                }
            } else if transfer_encoding
                .as_deref()
                .is_some_and(|value| value.eq_ignore_ascii_case("chunked"))
            {
                (_, complete) = read_chunked(&mut stream, &state);
            }
            state.lock().expect("origin state").last_complete = Some(complete);
        }
        let state = state.lock().expect("origin state");
        let body = serde_json::json!({
            "received": state.received,
            "receivedBeforeSourceDone": state.received_before_source_done,
            "sourceDoneAtFirstRead": state.source_done_at_first_read,
            "contentLength": head_value(&head, "content-length"),
            "transferEncoding": transfer_encoding,
            "complete": state.last_complete,
            "overrun": state.overrun,
        })
        .to_string();
        let _ = stream.write_all(
            format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        );
    } else if is_get && path.starts_with("/sink-state") {
        let state = state.lock().expect("origin state");
        let body =
            serde_json::json!({ "received": state.received, "complete": state.last_complete })
                .to_string();
        let _ = stream.write_all(
            format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        );
    } else if is_get && path.starts_with("/upload-state") {
        // The callee side of the stub-upload legs observes streaming
        // through this flag: the object checks whether the source response
        // has finished when its own handler starts.
        let state = state.lock().expect("origin state");
        let body = serde_json::json!({ "sourceDone": state.source_done }).to_string();
        let _ = stream.write_all(
            format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        );
    } else if is_get && path.starts_with("/reset") {
        *state.lock().expect("origin state") = OriginState {
            source_done: true,
            ..OriginState::default()
        };
        let body = "{}";
        let _ = stream.write_all(
            format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        );
    } else {
        let _ = stream
            .write_all(b"HTTP/1.1 418 whatever\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
    }
}

/// The deterministic origin: raw TCP with a small receive buffer (inherited
/// by every accepted socket on Linux), a thread per connection so the
/// source response streams while the sink upload arrives, and shared
/// source/sink state so the transcript records streaming as booleans.
fn serve_origin(listener: TcpListener, state: Arc<Mutex<OriginState>>, shutdown: Arc<AtomicBool>) {
    // Nonblocking accept so the guard's shutdown flag reaps the thread:
    // a blocking `incoming()` would hold the listener until process exit.
    listener.set_nonblocking(true).expect("nonblocking origin");
    loop {
        if shutdown.load(Ordering::SeqCst) {
            return;
        }
        match listener.accept() {
            Ok((stream, _)) => {
                let state = Arc::clone(&state);
                std::thread::spawn(move || serve_connection(stream, state));
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(_) => {
                if shutdown.load(Ordering::SeqCst) {
                    return;
                }
            }
        }
    }
}

fn shrink_recv_buffer(listener: &TcpListener) {
    let fd = listener.as_fd().as_raw_fd();
    let size = SINK_RCVBUF;
    let ret = unsafe {
        libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_RCVBUF,
            &size as *const _ as *const libc::c_void,
            std::mem::size_of_val(&size) as libc::socklen_t,
        )
    };
    assert_eq!(ret, 0, "setsockopt SO_RCVBUF");
}

fn boot_case(prefix: &str) -> (tempfile::TempDir, TestNode, String) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind origin");
    shrink_recv_buffer(&listener);
    let origin_port = listener.local_addr().expect("origin addr").port();
    let state = Arc::new(Mutex::new(OriginState {
        source_done: true,
        ..OriginState::default()
    }));
    let (shutdown, thread) = {
        let state = Arc::clone(&state);
        let shutdown = Arc::new(AtomicBool::new(false));
        let thread = std::thread::spawn({
            let shutdown = Arc::clone(&shutdown);
            move || serve_origin(listener, state, shutdown)
        });
        (shutdown, thread)
    };
    let project = fixture_tempdir(prefix);
    copy_dir(&fixture_dir(), project.path(), origin_port);
    let mut node = TestNode::boot(project.path());
    // Reaped with the node, so the listener is released when the test ends
    // instead of at process exit.
    node._origin_guard = Some(OriginGuard {
        shutdown,
        thread: Some(thread),
    });
    let origin = format!("127.0.0.1:{origin_port}");
    get(&origin, "/reset").expect("reset origin");
    (project, node, origin)
}

fn json_of(body: &str) -> serde_json::Value {
    serde_json::from_str(body).unwrap_or_else(|error| panic!("result JSON ({error}): {body}"))
}

fn field<'a>(out: &'a serde_json::Value, name: &str) -> &'a serde_json::Value {
    out.get(name)
        .unwrap_or_else(|| panic!("{name} missing: {out}"))
}

#[test]
fn streaming_passthrough_upload() {
    let (_project, node, _origin) = boot_case("cello-fetch-streaming-passthrough-");
    let (status, body) = get(&node.public, "/upload/passthrough").expect("passthrough route");
    assert_eq!(status, 200, "passthrough route: {body}");
    let out = json_of(&body);
    // The whole 32 MiB arrives, framed with the length the source response
    // advertised — and the sink's first byte arrives before the source ends,
    // which a buffering runtime reverses (fail-before: the fetch rejects
    // with `not owned`, and the buffered control below shows `streamed`
    // false with `sourceDoneAtFirstRead` true).
    assert_eq!(field(&out, "received").as_u64(), Some(BODY_BYTES), "{out}");
    assert_eq!(
        field(&out, "contentLength").as_str(),
        Some(BODY_BYTES.to_string()).as_deref(),
        "{out}"
    );
    assert_eq!(
        field(&out, "transferEncoding"),
        &serde_json::Value::Null,
        "{out}"
    );
    assert!(
        field(&out, "receivedBeforeSourceDone")
            .as_u64()
            .unwrap_or(0)
            > 0,
        "sink saw no byte before the source finished: {out}"
    );
    assert_eq!(
        field(&out, "sourceDoneAtFirstRead"),
        &serde_json::Value::Bool(false),
        "{out}"
    );
}

#[test]
fn streaming_buffered_control_does_not_stream() {
    let (_project, node, _origin) = boot_case("cello-fetch-streaming-buffered-");
    let (status, body) = get(&node.public, "/upload/buffered").expect("buffered route");
    assert_eq!(status, 200, "buffered route: {body}");
    let out = json_of(&body);
    // The control proves the harness discriminates: drained to memory first,
    // the source is done before the sink reads its first byte.
    assert_eq!(field(&out, "received").as_u64(), Some(BODY_BYTES), "{out}");
    assert_eq!(
        field(&out, "receivedBeforeSourceDone").as_u64(),
        Some(0),
        "{out}"
    );
    assert_eq!(
        field(&out, "sourceDoneAtFirstRead"),
        &serde_json::Value::Bool(true),
        "{out}"
    );
}

#[test]
fn streaming_multipart_upload() {
    let (_project, node, _origin) = boot_case("cello-fetch-streaming-multipart-");
    let (status, body) = get(&node.public, "/upload/multipart").expect("multipart route");
    assert_eq!(status, 200, "multipart route: {body}");
    let out = json_of(&body);
    let framed = field(&out, "framed").as_u64().expect("framed size");
    assert!(framed > BODY_BYTES, "{out}");
    // The framed byte count travels whole with the FixedLengthStream's own
    // length on the wire — and streams, like the passthrough.
    assert_eq!(field(&out, "received").as_u64(), Some(framed), "{out}");
    assert_eq!(
        field(&out, "contentLength").as_str(),
        Some(framed.to_string()).as_deref(),
        "{out}"
    );
    assert!(
        field(&out, "receivedBeforeSourceDone")
            .as_u64()
            .unwrap_or(0)
            > 0,
        "sink saw no byte before the source finished: {out}"
    );
    assert_eq!(
        field(&out, "sourceDoneAtFirstRead"),
        &serde_json::Value::Bool(false),
        "{out}"
    );
}

#[test]
fn abort_mid_upload_cancels_the_producer() {
    let (_project, node, origin) = boot_case("cello-fetch-streaming-abort-");
    let (status, body) = get(&node.public, "/upload/abort").expect("abort route");
    assert_eq!(status, 200, "abort route: {body}");
    let out = json_of(&body);
    let reason = field(&out, "reason");
    assert!(
        reason
            .get("message")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|message| message.contains("stop-it")),
        "fetch rejected with the abort reason: {out}"
    );
    assert_eq!(
        field(&out, "producerCancelled"),
        &serde_json::Value::Bool(true),
        "abort cancelled the producer: {out}"
    );
    // The torn-down upload must not report a completed framing: the sink
    // saw the disconnect before the terminal chunk.
    poll_until("abort framing", Duration::from_secs(30), || {
        let (_, body) = get(&origin, "/sink-state").ok()?;
        let state = json_of(&body);
        matches!(state.get("complete"), Some(serde_json::Value::Bool(false)))
            .then_some("incomplete".to_string())
    });
}
#[test]
fn short_fixed_length_upload_rejects() {
    // A FixedLengthStream that ends short of its advertised length closes
    // cleanly while its readable errors; sending it rejects the fetch
    // instead of deadlocking against a sink waiting for the rest of a
    // Content-Length framing both sides would otherwise wait out.
    let (_project, node, _origin) = boot_case("cello-fetch-streaming-short-");
    let (status, body) = get(&node.public, "/upload/short-fixed").expect("short-fixed route");
    assert_eq!(status, 200, "short-fixed route: {body}");
    let out = json_of(&body);
    assert_eq!(
        field(&out, "close"),
        &serde_json::Value::from("closed"),
        "{out}"
    );
    let send = field(&out, "send");
    assert_eq!(
        send.get("threw").and_then(serde_json::Value::as_str),
        Some("Error"),
        "short upload rejects: {out}"
    );
    assert!(
        send.get("message")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|message| message.contains("advertised length")),
        "rejection names the cause: {out}"
    );
}

#[test]
fn over_long_extension_stream_truncates_to_advertised_length() {
    // A plain stream carrying the length extension but yielding past it
    // sends exactly the advertised bytes with that Content-Length.
    let (_project, node, _origin) = boot_case("cello-fetch-streaming-over-");
    let (status, body) = get(&node.public, "/upload/expected-over").expect("expected-over route");
    assert_eq!(status, 200, "expected-over route: {body}");
    let out = json_of(&body);
    assert_eq!(field(&out, "received").as_u64(), Some(3), "{out}");
    assert_eq!(field(&out, "contentLength").as_str(), Some("3"), "{out}");
    // The sink stops at Content-Length, so an overrun would show this same
    // transcript: the bounded probe after the declared body proves the
    // sender handed off only "abc".
    assert_eq!(
        field(&out, "overrun"),
        &serde_json::Value::Bool(false),
        "{out}"
    );
}
#[test]
fn lying_short_source_rejects() {
    // A source whose Content-Length lies short fails the fetch instead of
    // delivering a truncated body.
    let (_project, node, _origin) = boot_case("cello-fetch-streaming-lieshort-");
    let (status, body) = get(&node.public, "/upload/lie-short").expect("lie-short route");
    assert_eq!(status, 200, "lie-short route: {body}");
    let out = json_of(&body);
    assert_eq!(
        field(&out, "threw").as_str(),
        Some("Error"),
        "short lie rejects: {out}"
    );
}

#[test]
fn lying_long_source_resolves_declared_bytes() {
    // A source whose Content-Length lies long resolves with exactly the
    // declared bytes.
    let (_project, node, _origin) = boot_case("cello-fetch-streaming-lielong-");
    let (status, body) = get(&node.public, "/upload/lie-long").expect("lie-long route");
    assert_eq!(status, 200, "lie-long route: {body}");
    let out = json_of(&body);
    assert_eq!(field(&out, "status").as_u64(), Some(200), "{out}");
    assert_eq!(field(&out, "byteLength").as_u64(), Some(50), "{out}");
}

#[test]
fn do_stub_passthrough_upload_streams() {
    // A fetched Response body uploads into a Durable Object stub adopted,
    // not owned-checked: the object sees all 32 MiB with the advertised
    // Content-Length, starting before the source finishes.
    let (_project, node, _origin) = boot_case("cello-do-stub-passthrough-");
    let (status, body) = get(&node.public, "/do/passthrough").expect("do passthrough route");
    assert_eq!(status, 200, "do passthrough route: {body}");
    let out = json_of(&body);
    assert_eq!(field(&out, "received").as_u64(), Some(BODY_BYTES), "{out}");
    assert_eq!(
        field(&out, "contentLength").as_str(),
        Some(BODY_BYTES.to_string()).as_deref(),
        "{out}"
    );
    assert_eq!(
        field(&out, "sourceDoneAtFirstByte"),
        &serde_json::Value::Bool(false),
        "object read body bytes before the source finished: {out}"
    );
    assert_eq!(
        field(&out, "ended"),
        &serde_json::Value::Bool(true),
        "object saw clean EOF after all bytes: {out}"
    );
    assert_eq!(field(&out, "readError"), &serde_json::Value::Null, "{out}");
}

#[test]
fn do_stub_js_stream_upload_streams_chunked() {
    // A plain JavaScript stream uploads into a stub chunked and streaming,
    // not buffered without a cap.
    let (_project, node, _origin) = boot_case("cello-do-stub-jsstream-");
    let (status, body) = get(&node.public, "/do/jsstream").expect("do jsstream route");
    assert_eq!(status, 200, "do jsstream route: {body}");
    let out = json_of(&body);
    assert_eq!(field(&out, "received").as_u64(), Some(BODY_BYTES), "{out}");
    assert_eq!(
        field(&out, "transferEncoding").as_str(),
        Some("chunked"),
        "{out}"
    );
    assert_eq!(
        field(&out, "sourceDoneAtFirstByte"),
        &serde_json::Value::Bool(false),
        "object read body bytes before the source finished: {out}"
    );
    assert_eq!(
        field(&out, "ended"),
        &serde_json::Value::Bool(true),
        "object saw clean EOF after all bytes: {out}"
    );
    assert_eq!(field(&out, "readError"), &serde_json::Value::Null, "{out}");
}

#[test]
fn do_stub_abort_cancels_the_producer() {
    // Aborting a stub upload mid-body rejects with the abort reason and
    // cancels the producer.
    let (_project, node, _origin) = boot_case("cello-do-stub-abort-");
    let (status, body) = get(&node.public, "/do/abort").expect("do abort route");
    assert_eq!(status, 200, "do abort route: {body}");
    let out = json_of(&body);
    let reason = field(&out, "reason");
    assert!(
        reason
            .get("message")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|message| message.contains("stop-it")),
        "stub fetch rejected with the abort reason: {out}"
    );
    assert_eq!(
        field(&out, "producerCancelled"),
        &serde_json::Value::Bool(true),
        "abort cancelled the producer: {out}"
    );
}
