// Copyright 2026 Ryuz Corp. Apache-2.0 license.

// A black-box runner, not node code: it boots the binary, stages a second
// version in-process, and polls TCP plus the node's logs with wall-clock
// deadlines, so the execution boundary's injected clock/filesystem/async
// rules do not apply to it.
#![allow(clippy::disallowed_methods)]

//! Removing `triggers.crons` disarms the schedule (L-44 review M1).
//!
//! A reserved `.cron` cell owns an alarm whose deadline is the next
//! occurrence. A deployment that drops `triggers.crons` removes the class,
//! and nothing used to touch that alarm again: the resident cell kept running
//! the old script and firing `scheduled()` every minute, and once the cell
//! moved to the new generation its wake entry re-activated a class that no
//! longer starts, logging a start failure on every pass, forever.
//!
//! The test arms a `* * * * *` schedule, deploys the same app without
//! `triggers`, and then requires both halves to stop: no `scheduled()` after
//! the adoption, and no repeating start failure for the retired cell.

use super::common;
use common::{announced, cello_command, set_nonblocking, LogPump};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStderr, ChildStdout, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const TOKEN: &str = "cron-disarm-fleet-token";
const SCRIPT: &str = "cron-disarm";

fn fixture_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/cron-disarm")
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
                // The cron cell sleeps between occurrences; a deploy that
                // removes its class then meets a wake entry rather than a
                // resident runtime.
                ("CELLO_IDLE_EVICT_S", "2"),
                // Scan every two seconds: an entry that survived is hinted
                // again almost at once, so one short window is enough.
                ("CELLO_WAKER_TICK_MS", "2000"),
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

fn request(addr: &str, method: &str, path: &str, headers: &[(&str, &str)]) -> (u16, String) {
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

/// Stage a version of `project` and make it current.
fn deploy(project: &Path) {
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
    .expect("build deployment");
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
            .expect("stage deployment");
        cello::deploy::activate(
            &bucket,
            &[cello::deploy::VersionRef {
                script: SCRIPT.to_string(),
                version: built.version.clone(),
            }],
            Some(SCRIPT),
        )
        .await
        .expect("activate deployment");
    });
}

#[test]
fn dropping_triggers_crons_disarms_the_schedule() {
    let dir = fixture_tempdir("cello-cron-disarm-");
    let project = dir.path().join("app");
    copy_dir(&fixture_dir(), &project);
    let mut node = TestNode::boot(&project);
    let ran = format!("{SCRIPT}: scheduled ran for * * * * *");
    // The schedule is armed on boot; a `* * * * *` occurrence is at most one
    // minute away, so one run proves the alarm is live.
    poll_until("the schedule fires", Duration::from_secs(120), || {
        (node.count(&ran) > 0).then(String::new)
    });

    // The same app, without `triggers`: the reserved class is gone.
    let config = project.join("wrangler.json");
    let mut wrangler: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&config).expect("read wrangler.json"))
            .expect("parse wrangler.json");
    wrangler
        .as_object_mut()
        .expect("wrangler object")
        .remove("triggers");
    std::fs::write(&config, wrangler.to_string()).expect("write wrangler.json");
    deploy(&project);
    let auth = format!("Bearer {TOKEN}");
    let (status, body) = request(
        &node.internal,
        "POST",
        "/reload",
        &[("Authorization", auth.as_str())],
    );
    assert_eq!(
        status, 200,
        "reload adopts the cron-less deployment: {body}"
    );
    assert!(body.contains("\"adopted\""), "reload adopts v2: {body}");
    // The adoption awaited the disarm, so the removed schedule is gone before
    // the new generation serves; disabling `disarm_removed` fails here.
    poll_until(
        "the removed schedule is disarmed",
        Duration::from_secs(10),
        || (node.count("cron schedule disarmed") > 0).then(String::new),
    );

    // The class is gone, so the cell cannot start or restore anywhere. One
    // failure is expected (the flip moves the cell, or the first overdue
    // scan finds it); what must not happen is the waker re-hinting a cell
    // that no node can ever run.
    //
    // The search is on the diagnostic's error text, not its "for <cell>:"
    // prefix: both halves are one line only because shell diagnostics hold
    // the stderr lock, and a split would hide the class name on a line of its
    // own. The equality below is what says "one whole line" -- a timeout here
    // must mean no failure was reported, never a failure that was reported in
    // two pieces.
    let failed = format!("for .cron:{SCRIPT}: no Worker exports Durable Object class .cron");
    let class_text = "no Worker exports Durable Object class .cron";
    poll_until(
        "the retired class fails to start",
        Duration::from_secs(75),
        || (node.count(class_text) > 0).then(String::new),
    );
    let class_count = node.count(class_text);
    let failed_count = node.count(&failed);
    if class_count != failed_count {
        let dump = node.dump();
        assert_eq!(
            class_count, failed_count,
            "a shell diagnostic must be one line, not two fragments\n{dump}"
        );
    }
    let start_failures = failed_count;
    let runs = node.count(&ran);
    // Several two-second scans: an entry that survived is hinted on each.
    // Logs are drained synchronously, so every line written before a snapshot
    // is in it; changes here are genuinely new output.
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(10) {
        let ran_now = node.count(&ran);
        if ran_now != runs {
            let dump = node.dump();
            assert_eq!(
                ran_now, runs,
                "scheduled() must stop once `triggers.crons` is removed\n{dump}"
            );
        }
        let failed_now = node.count(&failed);
        if failed_now != start_failures {
            let dump = node.dump();
            assert_eq!(
                failed_now, start_failures,
                "a retired `.cron` cell must not be re-activated by its wake entry\n{dump}"
            );
        }
        std::thread::sleep(Duration::from_millis(500));
    }
}
