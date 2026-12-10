// Apache-2.0 license.

// A black-box runner, not node code: it boots the real binary on a fixture,
// stops it through the internal listener, and reads the exit status the way a
// migration supervisor would.
#![allow(clippy::disallowed_methods)]

//! The `--require-drain-proof` stop contract.
//!
//! Cello's ordinary exit keeps `0` for any graceful stop, including one cut by
//! its deadline. A migration consumer that copies a bucket cannot use that as
//! proof: the drain says nothing about storage, and a local-only node never
//! wrote portable state at all. The flag turns the stop into a promise: exit
//! `0` only after the required mode drained, the bucket node-log record is
//! sealed (or was never published), and the local durability shutdown joined.
//! Every other outcome exits `4`, with a stderr summary — never a log line a
//! tenant controls or a rotation can delete.
//!
//! These cases boot real processes: a local-script node with no bucket proves
//! the fail-closed answers, and a deployed node on the development store
//! proves the clean path really seals in the bucket before it exits `0`.

mod common;

use common::{announced, cello_command};
use std::io::{BufRead, Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, ExitStatus, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Exit status of a stop that did not prove the complete contract.
const INCOMPLETE: i32 = 4;

fn fixture_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/drain-proof")
        .canonicalize()
        .expect("fixture exists")
}

fn copy_fixture(prefix: &str) -> tempfile::TempDir {
    let dir = tempfile::Builder::new()
        .prefix(prefix)
        .tempdir()
        .expect("tempdir");
    for file in ["wrangler.json", "worker.js"] {
        std::fs::copy(fixture_dir().join(file), dir.path().join(file)).expect("copy fixture");
    }
    dir
}

/// The shared runtime the deploy helpers run on. `asyncrt::set_host_handle`
/// asserts an exactly-once install for the whole test binary, so every test
/// reuses this one.
fn deploy_runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::LazyLock<tokio::runtime::Runtime> = std::sync::LazyLock::new(|| {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("deploy runtime");
        cello::asyncrt::set_host_handle(runtime.handle().clone());
        runtime
    });
    &RUNTIME
}

/// Deploy the fixture into a development store the node will open with
/// `--bucket cello-dev`, the same path `cello dev` uses.
fn deploy_fixture(project: &Path) {
    let state = project.join(".cello/dev");
    std::fs::create_dir_all(&state).expect("state dir");
    let database = state.join("objects.sqlite3");
    deploy_runtime().block_on(async {
        let bucket = cello::dev::open_local_bucket(&database).expect("open dev bucket");
        cello::fleet::validate_bucket(&bucket)
            .await
            .expect("validate bucket");
        bucket.probe_cas().await.expect("probe cas");
        let built = cello::deploy::build(&cello::deploy::Options {
            config: Some(project.to_path_buf()),
            bucket: None,
            endpoint: None,
            region: None,
            dry_run: false,
            json: false,
            vars: cello::deploy::VarOverrides::None,
            local_images: true,
            sourcemap: None,
            no_activate: false,
            read_roots: Vec::new(),
        })
        .expect("build fixture");
        cello::deploy::write(&bucket, &built)
            .await
            .expect("deploy fixture");
        cello::wake_format::ensure_ready(&bucket)
            .await
            .expect("ensure ready");
    });
}

/// What the bucket holds after the process exited: the node-log state (absent
/// when the session never published a log) and every `cells/` key, which is
/// the portable state a migration consumer copies.
fn bucket_after_exit(project: &Path, node: &str) -> (Option<String>, Vec<String>) {
    let database = project.join(".cello/dev/objects.sqlite3");
    deploy_runtime().block_on(async {
        let bucket = cello::dev::open_local_bucket(&database).expect("open dev bucket");
        let log_state = match bucket
            .get(&format!("nodes/{node}.json"))
            .await
            .expect("lease reads")
        {
            Some((bytes, _)) => {
                let lease: serde_json::Value =
                    serde_json::from_slice(&bytes).expect("lease parses");
                lease["log"]["state"].as_str().map(str::to_string)
            }
            None => None,
        };
        let cells = bucket
            .list("cells/")
            .await
            .expect("cells list")
            .iter()
            .map(|meta| meta.location.as_ref().to_string())
            .collect();
        (log_state, cells)
    })
}

/// The state of the node-log record in the bucket, or `None` when the session
/// published no log (per-cell acks need none).
fn node_log_state(project: &Path, node: &str) -> Option<String> {
    let database = project.join(".cello/dev/objects.sqlite3");
    deploy_runtime().block_on(async {
        let bucket = cello::dev::open_local_bucket(&database).expect("open dev bucket");
        match bucket
            .get(&format!("nodes/{node}.json"))
            .await
            .expect("lease reads")
        {
            Some((bytes, _)) => {
                let lease: serde_json::Value =
                    serde_json::from_slice(&bytes).expect("lease parses");
                lease["log"]["state"].as_str().map(str::to_string)
            }
            None => None,
        }
    })
}

/// A booted node and its announced addresses. Kills the child on drop, so a
/// failed assertion cannot leak a listener.
struct Node {
    child: Child,
    public: String,
    internal: String,
    lines: Arc<Mutex<Vec<String>>>,
    /// Both output collectors. Process exit does not synchronize them, so the
    /// stop joins them before any assertion reads the lines.
    readers: Vec<std::thread::JoinHandle<()>>,
}

impl Node {
    fn boot(project: &Path, extra_env: &[(&str, &str)], strict: bool, bucket: bool) -> Self {
        let mut command = cello_command(project, extra_env.iter().copied());
        command
            .arg("--no-control-plane")
            .arg("--listen")
            .arg("127.0.0.1:0")
            .arg("--internal-listen")
            .arg("127.0.0.1:0");
        if bucket {
            command.arg("--bucket").arg("cello-dev");
        }
        if strict {
            command.arg("--require-drain-proof");
        }
        // Keep the node's pinned id, replicas and reload state inside the
        // fixture, so the TempDir owns everything the child writes.
        command.env("CELLO_TEST_DATA_DIR", project.join(".test-data"));
        let mut child = command
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn cello");
        let stdout = child.stdout.take().expect("piped stdout");
        let stderr = child.stderr.take().expect("piped stderr");
        let lines: Arc<Mutex<Vec<String>>> = Arc::default();
        let mut readers = Vec::new();
        for stream in [
            Box::new(stdout) as Box<dyn Read + Send>,
            Box::new(stderr) as Box<dyn Read + Send>,
        ] {
            let lines = Arc::clone(&lines);
            readers.push(std::thread::spawn(move || {
                let mut reader = std::io::BufReader::new(stream);
                let mut line = String::new();
                while reader.read_line(&mut line).is_ok_and(|read| read > 0) {
                    lines
                        .lock()
                        .expect("announce lock")
                        .push(std::mem::take(&mut line));
                }
            }));
        }
        let mut node = Self {
            child,
            public: String::new(),
            internal: String::new(),
            lines,
            readers,
        };
        node.public = poll_until("boot", Duration::from_secs(180), || {
            if let Some(status) = node.child.try_wait().expect("poll child") {
                panic!("cello exited during boot: {status}: {}", node.output());
            }
            let public = announced(&node.lines, "cello listening on ")?;
            probe(&public, "/").then_some(public)
        });
        node.internal = poll_until("internal announce", Duration::from_secs(30), || {
            announced(&node.lines, "cello internal listening on ")
        });
        node
    }

    fn output(&self) -> String {
        self.lines.lock().expect("announce lock").join("")
    }

    /// POST a stop and wait for the process to exit. `preserve` keeps
    /// ownership for a same-node restart; otherwise the stop hands off.
    fn stop(&mut self, preserve: bool) -> ExitStatus {
        let path = if preserve {
            "/shutdown?handoff=preserve"
        } else {
            "/shutdown"
        };
        let status = post(&self.internal, path);
        assert_eq!(status, 200, "the internal shutdown route accepts the stop");
        let status = poll_until("stop", Duration::from_secs(90), || {
            self.child.try_wait().expect("poll child")
        });
        // `try_wait` says the process exited, not that the pipes drained. Join
        // the collectors so a caller cannot miss the final summary line.
        for reader in self.readers.drain(..) {
            reader.join().expect("output reader");
        }
        status
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn exit_code(status: ExitStatus) -> i32 {
    status
        .code()
        .expect("the stop ended through the shutdown path, not a signal")
}

fn poll_until<T>(what: &str, deadline: Duration, mut poll: impl FnMut() -> Option<T>) -> T {
    let started = Instant::now();
    loop {
        if let Some(value) = poll() {
            return value;
        }
        assert!(
            started.elapsed() < deadline,
            "{what} did not settle within {deadline:?}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn probe(addr: &str, path: &str) -> bool {
    let Ok(mut stream) = TcpStream::connect(addr) else {
        return false;
    };
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("read timeout");
    let wire = format!(
        "GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
    );
    if stream.write_all(wire.as_bytes()).is_err() {
        return false;
    }
    let mut raw = Vec::new();
    let _ = stream.read_to_end(&mut raw);
    let text = String::from_utf8_lossy(&raw);
    text.starts_with("HTTP/1.1 200") || text.starts_with("HTTP/1.0 200")
}

fn post(addr: &str, path: &str) -> u16 {
    let mut stream = TcpStream::connect(addr).expect("connect internal");
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .expect("read timeout");
    let wire = format!(
        "POST {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
    );
    stream.write_all(wire.as_bytes()).expect("write request");
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).expect("read answer");
    let text = String::from_utf8_lossy(&raw);
    text.split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .unwrap_or_else(|| panic!("no status code in {text:?}"))
}

/// Send one request that never answers and keep its socket open. The handler
/// writes to its cell first, then hangs inside the cell's event, so the cell
/// stays occupied until the process exits.
fn hold_cell(addr: &str) -> TcpStream {
    let mut stream = TcpStream::connect(addr).expect("connect public");
    let wire = format!(
        "GET /hold-cell HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
    );
    stream.write_all(wire.as_bytes()).expect("write hold");
    stream
}

/// How many `cells/` objects the development store holds right now. A second
/// process reads the same store the running node writes, which is how the test
/// learns the held handler's storage write is durable.
fn cells_present(project: &Path) -> usize {
    let database = project.join(".cello/dev/objects.sqlite3");
    deploy_runtime().block_on(async {
        let bucket = cello::dev::open_local_bucket(&database).expect("open dev bucket");
        bucket.list("cells/").await.expect("cells list").len()
    })
}

/// A local-script node owns no bucket, so it can never prove portable
/// durability: strict exits `4`, while the ordinary stop stays `0`.
#[test]
fn local_only_stop_never_claims_a_bucket_proof() {
    let project = copy_fixture("cello-drain-local-");
    let script = project.path().join("worker.js");
    let script = script.to_str().expect("utf-8 path").to_string();

    let mut ordinary = Node::boot(
        project.path(),
        &[
            ("CELLO_TEST_SCRIPT_PATH", script.as_str()),
            ("CELLO_TEST_SCRIPT_NAME", "drain-proof"),
            ("NO_COLOR", "1"),
        ],
        false,
        false,
    );
    assert_eq!(
        exit_code(ordinary.stop(true)),
        0,
        "the default stop is unchanged"
    );

    let mut strict = Node::boot(
        project.path(),
        &[
            ("CELLO_TEST_SCRIPT_PATH", script.as_str()),
            ("CELLO_TEST_SCRIPT_NAME", "drain-proof"),
            ("NO_COLOR", "1"),
        ],
        true,
        false,
    );
    assert_eq!(
        exit_code(strict.stop(true)),
        INCOMPLETE,
        "a local-only node must refuse to claim bucket durability"
    );
    let output = strict.output();
    assert!(
        output.contains("node_log=no-bucket-durability"),
        "the stderr summary names the missing proof: {output}"
    );
}

/// A deployed node on the development store proves its stop in the bucket.
/// Per-cell acks publish no session log (`NoRecord`), which is the accepted
/// proof that nothing was acknowledged outside the bucket; with bundling armed
/// the fleet sampler opens the gate and the close must seal; a handoff whose
/// cell cannot finish inside the budget exits `4`.
#[test]
fn bucket_stop_proves_no_record_and_refuses_a_cut_handoff() {
    // One deployment per node: each case must read only its own bucket state.
    let clean_project = copy_fixture("cello-drain-clean-");
    deploy_fixture(clean_project.path());
    let clean_db = clean_project
        .path()
        .join(".cello/dev/objects.sqlite3")
        .to_str()
        .expect("utf-8 path")
        .to_string();
    let mut clean = Node::boot(
        clean_project.path(),
        &[
            ("CELLO_INTERNAL_DEV_STORE", clean_db.as_str()),
            ("CELLO_NODE", "drain-proof-node"),
            ("NO_COLOR", "1"),
        ],
        true,
        true,
    );
    // A real acknowledged write: the response is held until durability covers
    // it, so a `200` here means the stop has committed data to prove.
    assert!(
        probe(&clean.public, "/touch"),
        "the fixture writes and answers"
    );
    assert_eq!(exit_code(clean.stop(true)), 0, "a proven stop exits zero");
    let (log_state, cells) = bucket_after_exit(clean_project.path(), "drain-proof-node");
    assert_eq!(
        log_state, None,
        "per-cell acks publish no session log: this leg is the NoRecord proof"
    );
    assert!(
        cells.iter().any(|key| key.contains("/ltx/")),
        "the acknowledged write must be a per-cell bucket object, got {cells:?}"
    );

    // The sealed proof, black-box. `CELLO_BUCKET_BUNDLES=1` plus the fleet
    // sampler's gate (the node's own format-3 lease is in the sample) arms
    // bundling, whose record-before-first-ack is the bucket session the close
    // must seal. Keep writing until the record appears; no fixed sleep.
    let sealed_project = copy_fixture("cello-drain-sealed-");
    deploy_fixture(sealed_project.path());
    let sealed_db = sealed_project
        .path()
        .join(".cello/dev/objects.sqlite3")
        .to_str()
        .expect("utf-8 path")
        .to_string();
    let mut sealed = Node::boot(
        sealed_project.path(),
        &[
            ("CELLO_INTERNAL_DEV_STORE", sealed_db.as_str()),
            ("CELLO_NODE", "drain-proof-node"),
            // The sampler arms bundles only in bucket posture; the switch
            // alone only permits the operator-selected path.
            ("CELLO_DURABILITY", "bucket"),
            ("CELLO_BUCKET_BUNDLES", "1"),
            ("CELLO_REBALANCE_INTERVAL_MS", "100"),
            ("NO_COLOR", "1"),
        ],
        true,
        true,
    );
    poll_until("bucket-session record", Duration::from_secs(90), || {
        assert!(
            probe(&sealed.public, "/touch"),
            "the bundled fixture writes and answers"
        );
        node_log_state(sealed_project.path(), "drain-proof-node")
    });
    assert_eq!(exit_code(sealed.stop(true)), 0, "a sealed stop exits zero");
    let (sealed_state, sealed_cells) = bucket_after_exit(sealed_project.path(), "drain-proof-node");
    assert_eq!(
        sealed_state.as_deref(),
        Some("sealed"),
        "the bucket-session record must be sealed at exit 0"
    );
    assert!(
        sealed_cells.iter().any(|key| key.contains("/ltx/")),
        "the acknowledged write must be a per-cell bucket object: {sealed_cells:?}"
    );

    // A handler that never answers keeps its cell occupied, so a handoff with
    // a one-second budget cannot drain: the deadline, not machine speed, is
    // what says so.
    let cut_project = copy_fixture("cello-drain-cut-");
    deploy_fixture(cut_project.path());
    let cut_db = cut_project
        .path()
        .join(".cello/dev/objects.sqlite3")
        .to_str()
        .expect("utf-8 path")
        .to_string();
    let mut cut = Node::boot(
        cut_project.path(),
        &[
            ("CELLO_INTERNAL_DEV_STORE", cut_db.as_str()),
            ("CELLO_NODE", "drain-proof-node"),
            ("CELLO_SHUTDOWN_TOTAL_MS", "1000"),
            ("NO_COLOR", "1"),
        ],
        true,
        true,
    );
    let _held = hold_cell(&cut.public);
    // The handler's storage write is in the bucket by the time the cell is
    // reachable from another process, and the handler then never returns.
    poll_until("held cell write", Duration::from_secs(60), || {
        (cells_present(cut_project.path()) > 0).then_some(())
    });
    assert_eq!(
        exit_code(cut.stop(false)),
        INCOMPLETE,
        "a deadline-cut handoff is not proof"
    );
    let output = cut.output();
    assert!(
        output.contains("mode=Handoff") && output.contains("drained=false"),
        "the stderr summary reports the cut handoff drain: {output}"
    );
    assert!(
        output.contains("a Handoff stop is per-node"),
        "a handoff without the opt-in is refused for its mode, not only its drain: {output}"
    );

    // The ordinary stop is unchanged: no flag, no proof requirement.
    let ordinary_project = copy_fixture("cello-drain-default-");
    deploy_fixture(ordinary_project.path());
    let ordinary_db = ordinary_project
        .path()
        .join(".cello/dev/objects.sqlite3")
        .to_str()
        .expect("utf-8 path")
        .to_string();
    let mut ordinary = Node::boot(
        ordinary_project.path(),
        &[
            ("CELLO_INTERNAL_DEV_STORE", ordinary_db.as_str()),
            ("CELLO_NODE", "drain-proof-node"),
            ("NO_COLOR", "1"),
        ],
        false,
        true,
    );
    assert_eq!(
        exit_code(ordinary.stop(true)),
        0,
        "without the flag the ordinary stop still exits zero"
    );
}
