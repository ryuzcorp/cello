// Service-binding explicit-abort conformance (M1). Apache-2.0.
// A black-box runner, not node code: it boots the real `cello dev` binary
// with a caller worker bound to a callee service over a shared D1
// database, aborts the service fetch from the caller, and asserts the
// workerd ground truth pinned in
// scripts/workerd-diff/transcripts/disconnect (cases.svcAbort, flag off):
// the caller rejects with AbortError and runs on, while the callee is
// torn down with no signal row and no completion row.
#![allow(clippy::disallowed_methods)]

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use super::common;
use common::cello_command;

fn fixture_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/svc-abort")
        .canonicalize()
        .expect("fixture exists")
}

fn copy_dir(src: &Path, dst: &Path) {
    for file in ["wrangler.json", "worker.js"] {
        std::fs::copy(src.join(file), dst.join(file)).expect("copy fixture");
    }
}

/// Deploy the callee into the caller project's dev bucket before `dev`
/// boots, so the node loads both scripts (same pattern as the svc-do-stub
/// suite: `dev` deploys the caller itself and becomes primary, while the
/// callee's named pointer stays for the service binding to resolve).
fn preseed_callee(app_project: &Path, callee_src: &Path) {
    let state = app_project.join(".cello/dev");
    std::fs::create_dir_all(state.join("runtime")).expect("state dir");
    let database = state.join("objects.sqlite3");
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    cello::asyncrt::set_host_handle(rt.handle().clone());
    rt.block_on(async {
        let bucket = cello::dev::open_local_bucket(&database).expect("open dev bucket");
        cello::fleet::validate_bucket(&bucket)
            .await
            .expect("validate bucket");
        bucket.probe_cas().await.expect("probe cas");
        let built = cello::deploy::build(&cello::deploy::Options {
            config: Some(callee_src.to_path_buf()),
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
        .expect("build callee");
        cello::deploy::write(&bucket, &built)
            .await
            .expect("write callee");
        cello::wake_format::ensure_ready(&bucket)
            .await
            .expect("ensure ready");
    });
}

struct TestNode {
    child: Child,
    public: String,
}

impl Drop for TestNode {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn boot(project: &Path) -> TestNode {
    let mut child = cello_command(project, [("NO_COLOR", "1")])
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
    let announced: Arc<Mutex<Vec<String>>> = Arc::default();
    let lines = Arc::clone(&announced);
    std::thread::spawn(move || {
        use std::io::BufRead;
        let reader = std::io::BufReader::new(stderr);
        for line in reader.lines().map_while(Result::ok) {
            lines.lock().expect("announce lock").push(line);
        }
    });
    let start = Instant::now();
    let public = loop {
        if let Some(status) = child.try_wait().expect("poll child") {
            panic!("cello dev exited during boot: {status}");
        }
        let found = announced
            .lock()
            .expect("announce lock")
            .iter()
            .find_map(|line| line.strip_prefix("cello listening on ").map(str::to_string));
        if let Some(addr) = found {
            let addr = addr
                .split_whitespace()
                .next()
                .expect("listening addr")
                .to_string();
            if get(&addr, "/reset").is_ok() {
                break addr;
            }
        }
        if start.elapsed() > Duration::from_secs(120) {
            panic!("boot: condition unmet within the deadline");
        }
        std::thread::sleep(Duration::from_millis(200));
    };
    TestNode { child, public }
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

fn get_json(addr: &str, path: &str) -> serde_json::Value {
    let (status, body) = get(addr, path).unwrap_or_else(|error| panic!("GET {path}: {error}"));
    assert_eq!(status, 200, "GET {path} status");
    serde_json::from_str(&body).unwrap_or_else(|error| panic!("GET {path} json: {error}: {body:?}"))
}

#[test]
fn service_abort_tears_down_the_callee() {
    let fixture = fixture_dir();
    let dir = tempfile::Builder::new()
        .prefix("svc-abort")
        .tempdir()
        .expect("fixture tempdir");
    let project = dir.path().join("caller");
    std::fs::create_dir_all(&project).expect("project dir");
    copy_dir(&fixture.join("caller"), &project);
    preseed_callee(&project, &fixture.join("callee"));
    let node = boot(&project);

    let run = get_json(&node.public, "/run");
    assert_eq!(
        run["settled"], "rejected: The operation was aborted",
        "the caller must reject with AbortError: {run}"
    );
    assert_eq!(run["afterAwait"], true, "code after the await runs: {run}");
    assert_eq!(run["done"], true, "the handler runs to its end: {run}");
    let callee = &run["callee"];
    assert!(
        callee.get("start").is_some(),
        "the callee ran before the abort: {run}"
    );
    assert!(
        callee.get("after").is_none(),
        "the torn-down callee must not complete its sleep: {run}"
    );
    assert!(
        callee.get("signal").is_none(),
        "with the flag off the callee signal never fires, even for teardown: {run}"
    );
    // The absence above is vacuous mid-sleep: the callee only proves torn
    // down once its 2 s sleep would have completed. Re-read after that.
    std::thread::sleep(Duration::from_millis(2500));
    let state = get_json(&node.public, "/state");
    let callee = &state["log"];
    assert!(
        callee.get("start").is_some(),
        "the callee ran before the abort: {state}"
    );
    assert!(
        callee.get("after").is_none(),
        "the torn-down callee must not complete its sleep: {state}"
    );
    assert!(
        callee.get("signal").is_none(),
        "with the flag off the callee signal never fires, even for teardown: {state}"
    );
}
