// Modified by Ryuz Corp (Cello): outbound stream-body conformance, ported
// from cellDST's denoland/celld#324 regression (meln1k/cellDST d49d71f).
// Apache-2.0.

// A black-box runner, not node code: it boots the binary, copies the
// fixture, and reads TCP with wall-clock deadlines, so the execution
// boundary's injected clock/filesystem/async rules do not apply to it.
#![allow(clippy::disallowed_methods)]

//! An outbound `fetch()` sends a stream body as it is produced (upstream
//! denoland/celld#324): a JavaScript `ReadableStream` (a `FixedLengthStream`
//! wrapping another fetch's response body in multipart framing) and that
//! response body passed through as is.
//!
//! The source stays within a fixed payload window of the sink throughout the
//! transfer, excluding multipart framing: buffering the body, or a large tail
//! of it, stalls this handshake and fails. The sink checks its digest, and a
//! `FixedLengthStream` body arrives with its `Content-Length`.
//!
//! An upload refused before dispatch (no egress, exhausted subrequest budget)
//! cancels its producer without awaiting a producer cancel that never
//! settles, and an aborted pending upload rejects with the abort reason and
//! cancels its producer.

use super::common;
use common::{announced, cello_command, forward_announce};
use sha2::{Digest, Sha256};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// The source body: large enough to span many chunks on every hop.
const SOURCE_BYTES: usize = 4 << 20;
const CHUNK_BYTES: usize = 64 << 10;
/// How far the source may run ahead of what the sink has read.
const PAYLOAD_WINDOW: u64 = 1 << 20;
/// How long the source waits for the sink to catch up before it declares the
/// window exceeded: a buffering runtime never lets the sink read early.
const SOURCE_HOLD: Duration = Duration::from_secs(8);
const HEAD: &[u8] = b"--b\r\nContent-Disposition: form-data; name=\"file\"; filename=\"f\"\r\n\r\n";
const TAIL: &[u8] = b"\r\n--b--\r\n";

fn fixture_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/fetch-stream-body")
        .canonicalize()
        .expect("fixture exists")
}

fn copy_fixture(dst: &Path, upstream_port: u16) {
    std::fs::create_dir_all(dst).expect("project dir");
    for entry in std::fs::read_dir(fixture_dir()).expect("read fixture") {
        let entry = entry.expect("fixture entry");
        let text = std::fs::read_to_string(entry.path()).expect("fixture file");
        std::fs::write(
            dst.join(entry.file_name()),
            text.replace("__UPSTREAM_PORT__", &upstream_port.to_string()),
        )
        .expect("write fixture file");
    }
}

#[derive(Default)]
struct Upstream {
    /// Body bytes the sink has read so far.
    sink_received: AtomicU64,
    multipart: AtomicBool,
    window_exceeded: AtomicBool,
    shutdown: AtomicBool,
}

/// Read a request head: the request line and the lower-cased headers.
fn read_head(reader: &mut impl BufRead) -> Option<(String, Vec<(String, String)>)> {
    let mut line = String::new();
    reader.read_line(&mut line).ok()?;
    let request_line = line.trim_end().to_string();
    let mut headers = Vec::new();
    loop {
        line.clear();
        reader.read_line(&mut line).ok()?;
        let line = line.trim_end();
        if line.is_empty() {
            break;
        }
        let (name, value) = line.split_once(':')?;
        headers.push((name.trim().to_ascii_lowercase(), value.trim().to_string()));
    }
    Some((request_line, headers))
}

/// An asymmetric chunk pattern, so a reordered or duplicated chunk changes
/// the sink's digest.
fn source_chunk(index: usize) -> Vec<u8> {
    (0..CHUNK_BYTES)
        .map(|i| (i.wrapping_mul(73) + (i >> 8) * 19 + index * 41) as u8)
        .collect()
}

/// Send the source one chunk at a time, each only once the sink has read to
/// within `PAYLOAD_WINDOW` of it.
fn serve_source(mut stream: TcpStream, upstream: &Upstream) {
    let head = format!(
        "HTTP/1.1 200 OK\r\ncontent-type: application/octet-stream\r\n\
         content-length: {SOURCE_BYTES}\r\nconnection: close\r\n\r\n"
    );
    if stream.write_all(head.as_bytes()).is_err() {
        return;
    }
    let prefix = if upstream.multipart.load(Ordering::SeqCst) {
        HEAD.len() as u64
    } else {
        0
    };
    for index in 0..SOURCE_BYTES / CHUNK_BYTES {
        let sent = ((index + 1) * CHUNK_BYTES) as u64;
        let deadline = Instant::now() + SOURCE_HOLD;
        while sent.saturating_sub(
            upstream
                .sink_received
                .load(Ordering::SeqCst)
                .saturating_sub(prefix),
        ) > PAYLOAD_WINDOW
        {
            if Instant::now() >= deadline {
                upstream.window_exceeded.store(true, Ordering::SeqCst);
                return;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        if stream.write_all(&source_chunk(index)).is_err() {
            return;
        }
    }
}

/// Read `length` body bytes, counting each read as it arrives.
fn read_counted(
    reader: &mut impl Read,
    mut length: u64,
    upstream: &Upstream,
    digest: &mut Sha256,
) -> Option<()> {
    let mut buffer = vec![0; 64 * 1024];
    while length > 0 {
        let want = buffer.len().min(length as usize);
        let read = reader.read(&mut buffer[..want]).ok()?;
        if read == 0 {
            return None;
        }
        digest.update(&buffer[..read]);
        upstream
            .sink_received
            .fetch_add(read as u64, Ordering::SeqCst);
        length -= read as u64;
    }
    Some(())
}

fn serve_sink(mut reader: BufReader<TcpStream>, headers: &[(String, String)], upstream: &Upstream) {
    let header = |name: &str| {
        headers
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.clone())
    };
    let content_length = header("content-length");
    let chunked = header("transfer-encoding").is_some_and(|value| value.contains("chunked"));
    let mut digest = Sha256::new();
    let complete = if chunked {
        loop {
            let mut size = String::new();
            if reader.read_line(&mut size).is_err() {
                break false;
            }
            let Ok(size) = u64::from_str_radix(size.trim().split(';').next().unwrap(), 16) else {
                break false;
            };
            if size == 0 {
                let mut trailer = String::new();
                let _ = reader.read_line(&mut trailer);
                break true;
            }
            if read_counted(&mut reader, size, upstream, &mut digest).is_none() {
                break false;
            }
            let mut crlf = [0; 2];
            if reader.read_exact(&mut crlf).is_err() {
                break false;
            }
        }
    } else {
        let length = content_length
            .as_deref()
            .and_then(|value| value.parse().ok())
            .unwrap_or(0);
        read_counted(&mut reader, length, upstream, &mut digest).is_some()
    };
    let body = serde_json::json!({
        "complete": complete,
        "received": upstream.sink_received.load(Ordering::SeqCst),
        "contentLength": content_length,
        "chunked": chunked,
        "sha256": format!("{:x}", digest.finalize()),
    })
    .to_string();
    let _ = reader.get_mut().write_all(
        format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\
             connection: close\r\n\r\n{body}",
            body.len()
        )
        .as_bytes(),
    );
}

/// The source and sink origin, in the test process. The listener stops
/// accepting once the guard drops.
struct UpstreamGuard {
    upstream: Arc<Upstream>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Drop for UpstreamGuard {
    fn drop(&mut self) {
        self.upstream.shutdown.store(true, Ordering::SeqCst);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn start_upstream(upstream: Arc<Upstream>) -> (u16, UpstreamGuard) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("the upstream binds");
    listener
        .set_nonblocking(true)
        .expect("nonblocking upstream listener");
    let port = listener.local_addr().unwrap().port();
    let thread = std::thread::spawn({
        let upstream = Arc::clone(&upstream);
        move || {
            while !upstream.shutdown.load(Ordering::SeqCst) {
                let stream = match listener.accept() {
                    Ok((stream, _)) => stream,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(5));
                        continue;
                    }
                    Err(_) => return,
                };
                stream.set_nonblocking(false).expect("blocking stream");
                let upstream = Arc::clone(&upstream);
                std::thread::spawn(move || {
                    let mut reader = BufReader::new(stream);
                    let Some((request_line, headers)) = read_head(&mut reader) else {
                        return;
                    };
                    if request_line.starts_with("GET /source") {
                        serve_source(reader.into_inner(), &upstream);
                    } else if request_line.starts_with("POST /sink") {
                        serve_sink(reader, &headers, &upstream);
                    }
                });
            }
        }
    });
    (
        port,
        UpstreamGuard {
            upstream,
            thread: Some(thread),
        },
    )
}

/// A booted `cello dev`, killed on drop so a failing assertion cannot leak
/// it.
struct TestNode {
    child: Child,
    public: String,
}

impl TestNode {
    fn boot(project: &Path) -> Self {
        let mut child = cello_command(project, [("NO_COLOR", "1")])
            .arg("dev")
            .arg(project)
            .args(["--port", "0", "--no-watch", "--logs"])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn cello dev");
        let lines: Arc<Mutex<Vec<String>>> = Arc::default();
        forward_announce(
            child.stderr.take().expect("piped stderr"),
            Arc::clone(&lines),
        );
        // The kill-on-drop guard exists before the readiness poll, so a boot
        // timeout or an early child exit cannot leak a running server.
        let mut node = Self {
            child,
            public: String::new(),
        };
        let deadline = Instant::now() + Duration::from_secs(120);
        loop {
            if let Some(status) = node.child.try_wait().expect("poll child") {
                panic!("cello dev exited during boot: {status}");
            }
            if let Some(public) = announced(&lines, "cello listening on ") {
                if request(&public, "/health")
                    .is_some_and(|response| response.starts_with("HTTP/1.1 200"))
                {
                    node.public = public;
                    return node;
                }
            }
            assert!(Instant::now() < deadline, "cello dev did not become ready");
            std::thread::sleep(Duration::from_millis(100));
        }
    }
}

impl Drop for TestNode {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// One request on a fresh connection; `None` while nothing listens yet.
fn request(addr: &str, path: &str) -> Option<String> {
    let mut stream = TcpStream::connect(addr).ok()?;
    stream
        .set_read_timeout(Some(Duration::from_secs(60)))
        .expect("a read timeout");
    stream
        .write_all(
            format!("GET {path} HTTP/1.1\r\nhost: localhost\r\nconnection: close\r\n\r\n")
                .as_bytes(),
        )
        .expect("the request is written");
    let mut response = String::new();
    stream
        .read_to_string(&mut response)
        .unwrap_or_else(|error| panic!("GET {path} got no answer: {error}"));
    Some(response)
}

fn json_body(context: &str, response: &str) -> serde_json::Value {
    let body = response
        .split_once("\r\n\r\n")
        .map(|(_, body)| body)
        .unwrap_or_else(|| panic!("{context}: no response body: {response}"));
    serde_json::from_str(body).unwrap_or_else(|error| panic!("{context}: {error}: {response}"))
}

fn boot() -> (tempfile::TempDir, Arc<Upstream>, UpstreamGuard, TestNode) {
    let upstream = Arc::new(Upstream::default());
    let (upstream_port, guard) = start_upstream(Arc::clone(&upstream));
    let dir = tempfile::Builder::new()
        .prefix("cello-fetch-stream-body-")
        .tempdir()
        .expect("tempdir");
    let project = dir.path().join("app");
    copy_fixture(&project, upstream_port);
    let node = TestNode::boot(&project);
    (dir, upstream, guard, node)
}

#[test]
fn fetch_streams_a_stream_request_body_within_a_fixed_window() {
    let (_dir, upstream, _guard, node) = boot();

    let response = request(&node.public, "/?mode=response").expect("cello still listens");
    assert!(
        response.starts_with("HTTP/1.1 200") && response.contains("streamed response"),
        "{response}"
    );

    for mode in ["multipart", "passthrough"] {
        upstream.sink_received.store(0, Ordering::SeqCst);
        upstream
            .multipart
            .store(mode == "multipart", Ordering::SeqCst);
        upstream.window_exceeded.store(false, Ordering::SeqCst);
        let response =
            request(&node.public, &format!("/?mode={mode}")).expect("cello still listens");
        assert!(response.starts_with("HTTP/1.1 200"), "{mode}: {response}");
        let json = json_body(mode, &response);
        let length = json["length"].as_u64().unwrap();
        let sink = &json["sink"];
        assert_eq!(sink["complete"], true, "{mode}: {json}");
        assert_eq!(sink["received"].as_u64(), Some(length), "{mode}: {json}");
        assert!(
            !upstream.window_exceeded.load(Ordering::SeqCst),
            "{mode}: source exceeded the fixed outstanding-payload window: {json}"
        );
        let mut expected = Sha256::new();
        if mode == "multipart" {
            expected.update(HEAD);
        }
        for index in 0..SOURCE_BYTES / CHUNK_BYTES {
            expected.update(source_chunk(index));
        }
        if mode == "multipart" {
            expected.update(TAIL);
        }
        assert_eq!(
            sink["sha256"],
            format!("{:x}", expected.finalize()),
            "{mode}: {json}"
        );
        // Both bodies have a known length: the passthrough source's
        // Content-Length, the FixedLengthStream's declared one.
        assert_eq!(sink["contentLength"], length.to_string(), "{mode}: {json}");
        assert_eq!(sink["chunked"], false, "{mode}: {json}");
    }
}

#[test]
fn refused_stream_uploads_cancel_their_producers() {
    let (_dir, _upstream, _guard, node) = boot();
    for (mode, error) in [("denied", "not permitted"), ("limited", "subrequest limit")] {
        let response =
            request(&node.public, &format!("/?mode={mode}")).expect("cello still listens");
        let json = json_body(mode, &response);
        let errors = json["errors"]
            .as_array()
            .unwrap_or_else(|| panic!("{mode}: fetch refusals: {json}"));
        assert_eq!(errors.len(), 3, "{mode}: {json}");
        assert!(
            errors.iter().all(|e| e.as_str().unwrap().contains(error)),
            "{mode}: {json}"
        );
        assert_eq!(
            json["cancelled"], 3,
            "{mode}: every refused upload must cancel its producer: {json}"
        );
        // Every cancelled body stays locked, as workerd leaves it: releasing
        // the reader would hand the app a fresh reader over a cancelled
        // stream. The third producer stalls in pull(), so its refusal
        // resumes the pump's parked read as done — the path that used to
        // release the lock on the way out.
        assert_eq!(
            json["locked"],
            serde_json::json!([true, true, true]),
            "{mode}: {json}"
        );
        assert_eq!(json["stalledLocked"], true, "{mode}: {json}");
        assert_eq!(
            json["regrab"],
            serde_json::json!(["locked", "locked", "locked"]),
            "{mode}: {json}"
        );
    }
}

#[test]
fn aborted_pending_upload_cancels_its_producer() {
    let (_dir, _upstream, _guard, node) = boot();
    let response = request(&node.public, "/?mode=aborted").expect("cello still listens");
    assert_eq!(
        json_body("aborted", &response),
        serde_json::json!({"cancelled": true, "reasonPreserved": true}),
        "{response}"
    );
}
