// Copyright 2026 Ryuz Corp. Apache-2.0 license.

// A black-box runner, not node code: it boots the binary, stages a second
// version in-process, and polls TCP plus the node's logs with wall-clock
// deadlines, so the execution boundary's injected clock/filesystem/async
// rules do not apply to it.
#![allow(clippy::disallowed_methods)]

//! A cron schedule whose arm failed is armed again once the node can route
//! to its cell (L-44).
//!
//! A cron cell has no client to wake it, so the node arms it after every
//! adoption. That arm used to be a one-shot: five tries, then silence until
//! the next deployment, because the pointer watcher's `Unchanged` rounds
//! never retried it. A deployment that landed while the node could not
//! activate the cron cell therefore never ran `scheduled()` at all.
//!
//! The test makes the arm fail without fault injection: the node may hold
//! one resident cell, and a request that never finishes occupies it while a
//! deployment adds `triggers.crons`. Once the arm has given up, the request's
//! client goes away and the slot frees. The schedule must then fire.

use super::common;
use common::{announced, cello_command, set_nonblocking, LogPump};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStderr, ChildStdout, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const TOKEN: &str = "cron-rearm-fleet-token";

fn fixture_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/cron-rearm")
        .canonicalize()
        .expect("fixture exists")
}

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
    std::fs::create_dir_all(dst).expect("copy fixture dir");
    for entry in std::fs::read_dir(src).expect("read fixture dir") {
        let entry = entry.expect("fixture entry");
        std::fs::copy(entry.path(), dst.join(entry.file_name())).expect("copy fixture file");
    }
}

/// A booted `cello dev`. Kills the child on drop, so a failing assertion
/// cannot leak a server onto its port.
struct TestNode {
    child: Child,
    public: String,
    internal: String,
    lines: Arc<Mutex<Vec<String>>>,
    stdout: ChildStdout,
    stderr: ChildStderr,
    out_pump: LogPump,
    err_pump: LogPump,
}

impl TestNode {
    fn boot(project: &Path) -> Self {
        let mut child = cello_command(
            project,
            [
                ("NO_COLOR", "1"),
                ("CELLO_OPERATOR_TOKEN", TOKEN),
                // One resident cell: the held request owns it.
                ("CELLO_MAX_RESIDENT_CELLS", "1"),
                // Each failed arm attempt waits out one operation deadline.
                ("CELLO_OPERATION_DEADLINE_MS", "2000"),
                ("CELLO_DEPLOY_POLL_S", "1"),
            ],
        )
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
        let stdout = child.stdout.take().expect("piped stdout");
        let stderr = child.stderr.take().expect("piped stderr");
        set_nonblocking(&stdout);
        set_nonblocking(&stderr);
        let lines: Arc<Mutex<Vec<String>>> = Arc::default();
        // Worker console output and the node's own log lines can land on
        // either stream; pump both on demand so a line the child wrote is
        // visible to the next snapshot without a second scheduling target.
        let mut node = Self {
            child,
            public: String::new(),
            internal: String::new(),
            lines,
            stdout,
            stderr,
            out_pump: LogPump::default(),
            err_pump: LogPump::default(),
        };
        let addrs = poll_until("boot", Duration::from_secs(180), || {
            node.pump();
            if let Some(status) = node.child.try_wait().expect("poll child") {
                let dump = node.dump();
                panic!("cello dev exited during boot: {status}: {dump}");
            }
            let public = announced(&node.lines, "cello listening on ")?;
            if !probe(&public, "/.well-known/cello/health") {
                return None;
            }
            let internal = announced(&node.lines, "cello internal listening on ")?;
            Some(format!("{public}\n{internal}"))
        });
        let mut addrs = addrs.splitn(2, '\n');
        node.public = addrs.next().expect("public addr").to_string();
        node.internal = addrs.next().expect("internal addr").to_string();
        node
    }

    fn pump(&mut self) {
        self.out_pump.drain(&mut self.stdout, &self.lines);
        self.err_pump.drain(&mut self.stderr, &self.lines);
    }

    fn count(&mut self, needle: &str) -> usize {
        self.pump();
        self.lines
            .lock()
            .expect("log lock")
            .iter()
            .filter(|line| line.contains(needle))
            .count()
    }

    fn dump(&mut self) -> String {
        self.pump();
        self.lines.lock().expect("log lock").join("")
    }
}

impl Drop for TestNode {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn send(addr: &str, method: &str, path: &str, headers: &[(&str, &str)]) -> TcpStream {
    let mut stream = TcpStream::connect(addr).expect("connect");
    let mut wire = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Length: 0\r\n"
    );
    for (name, value) in headers {
        wire.push_str(&format!("{name}: {value}\r\n"));
    }
    wire.push_str("\r\n");
    stream.write_all(wire.as_bytes()).expect("write request");
    stream
}

fn request(addr: &str, method: &str, path: &str, headers: &[(&str, &str)]) -> (u16, String) {
    let mut stream = send(addr, method, path, headers);
    stream
        .set_read_timeout(Some(Duration::from_secs(120)))
        .expect("read timeout");
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).expect("read response");
    let raw = String::from_utf8_lossy(&raw).into_owned();
    let (head, body) = raw.split_once("\r\n\r\n").unwrap_or((raw.as_str(), ""));
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse().ok())
        .unwrap_or(0);
    (status, body.to_string())
}

fn probe(addr: &str, path: &str) -> bool {
    let Ok(mut stream) = TcpStream::connect(addr) else {
        return false;
    };
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let wire = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    if stream.write_all(wire.as_bytes()).is_err() {
        return false;
    }
    let mut raw = Vec::new();
    let _ = stream.read_to_end(&mut raw);
    raw.starts_with(b"HTTP/1.1 200")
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

/// Stage `triggers.crons` as a new version and make it current.
fn deploy_with_crons(project: &Path) {
    let config = project.join("wrangler.json");
    let mut wrangler: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&config).expect("read wrangler.json"))
            .expect("parse wrangler.json");
    wrangler["triggers"] = serde_json::json!({ "crons": ["* * * * *"] });
    std::fs::write(&config, wrangler.to_string()).expect("write wrangler.json");
    let built = cello::deploy::build(&cello::deploy::Options {
        config: Some(project.to_path_buf()),
        bucket: None,
        endpoint: None,
        region: None,
        dry_run: false,
        json: false,
        vars: cello::deploy::VarOverrides::None,
        local_images: false,
        sourcemap: None,
        no_activate: true,
        read_roots: Vec::new(),
    })
    .expect("build v2");
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    cello::asyncrt::set_host_handle(rt.handle().clone());
    rt.block_on(async {
        let database = project.join(".cello/dev/objects.sqlite3");
        let bucket = cello::dev::open_local_bucket(&database).expect("open dev bucket");
        cello::fleet::validate_bucket(&bucket)
            .await
            .expect("validate bucket");
        bucket.probe_cas().await.expect("probe cas");
        cello::deploy::write_staged(&bucket, &built)
            .await
            .expect("stage v2");
        cello::deploy::activate(
            &bucket,
            &[cello::deploy::VersionRef {
                script: "cron-rearm".to_string(),
                version: built.version.clone(),
            }],
            Some("cron-rearm"),
        )
        .await
        .expect("activate v2");
    });
}

#[test]
fn a_failed_cron_arm_is_retried_once_the_cell_can_activate() {
    let dir = fixture_tempdir("cello-cron-rearm-");
    let project = dir.path().join("app");
    copy_dir(&fixture_dir(), &project);
    let mut node = TestNode::boot(&project);

    // Occupy the only resident slot. The request never answers; dropping
    // its connection below is what frees the slot.
    let hold = send(&node.public, "GET", "/hold", &[]);
    poll_until("the held cell runs", Duration::from_secs(60), || {
        (node.count("cron-rearm: holding the resident slot") > 0).then(String::new)
    });

    deploy_with_crons(&project);
    let auth = format!("Bearer {TOKEN}");
    let (status, body) = request(
        &node.internal,
        "POST",
        "/reload",
        &[("Authorization", auth.as_str())],
    );
    assert_eq!(status, 200, "reload adopts the cron deployment: {body}");
    assert!(body.contains("\"adopted\""), "reload adopts v2: {body}");

    // Every arm attempt waits behind the held slot until the arm gives up.
    poll_until("the cron arm gives up", Duration::from_secs(120), || {
        (node.count("cron schedule not reconciled") > 0).then(String::new)
    });
    // Nothing is redeployed from here on: a retry can only come from the
    // pointer watcher asking again on a round that found no change. Snapshot
    // the adoption count before freeing the slot; LogPump drains every line
    // synchronously, so an unchanged count proves the re-arm was not a
    // redeployment.
    let adopted_before = node.count("deployment_generation_adopted");
    drop(hold);

    // The slot is free and the pointer is unchanged. A `* * * * *` schedule
    // owes a run within the next minute boundary once it is armed.
    let start = Instant::now();
    loop {
        let adopted = node.count("deployment_generation_adopted");
        if adopted != adopted_before {
            let dump = node.dump();
            panic!(
                "re-arm required a new deployment (adopted {adopted_before} -> {adopted})\n{dump}"
            );
        }
        if node.count("cron-rearm: scheduled ran for * * * * *") > 0 {
            break;
        }
        if start.elapsed() >= Duration::from_secs(180) {
            let dump = node.dump();
            panic!(
                "scheduled() never ran after the failed arm: the schedule stayed silent\n{dump}"
            );
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}
