// Modified by Ryuz Corp (Cello): Queue/KV operator fetch gate; Queue/KV stub-RPC allowlists; Queue DLQ RPC refusal; Queue send cell-side validation; KV prototype-safe operator lookup. Apache-2.0.
// Copyright 2026 Deno Land Inc. Apache-2.0 license.
//
// Modified by Ryuz Corp (Cello): D1 export is operator-only;
// ephemeral-port boot (0077). Apache-2.0.

// A black-box runner, not node code: it boots the binary, copies fixtures,
// and polls TCP with wall-clock deadlines, so the execution boundary's
// injected clock/filesystem/async rules do not apply to it.
#![allow(clippy::disallowed_methods)]

//! Conformance for the D1 operator gate: a Worker that holds a D1 binding can
//! neither dump the database over stub RPC (`__d1Export`) nor over a crafted
//! `stub.fetch()` export, while the binding's own query/batch/exec and the
//! fetch query branch keep working. Every probe uses the Worker's own bound
//! database, so the suite passes whether or not a forged binding for another
//! database is possible.
//!
//! One `cello dev` boots the app fixture. There are no fixed sleeps: every
//! wait polls an observable condition with a deadline, and the server guard
//! kills the child on every exit path.

mod common;

use cello::js::d1_cell_scope;
use common::{announced, cello_command, forward_announce, NO_EXTRA_ENV};
use serde_json::Value;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

fn fixture_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/d1-export-gate")
        .canonicalize()
        .expect("fixture exists")
}

fn copy_dir(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).expect("create fixture dir");
    for file in ["wrangler.json", "worker.js"] {
        std::fs::copy(src.join(file), dst.join(file)).expect("copy fixture");
    }
}

/// A booted `cello dev` and its addresses. Kills the child on drop, so a
/// failing assertion cannot leak a server onto its port.
struct TestNode {
    child: Child,
    public: String,
    internal: String,
}

impl TestNode {
    fn boot(app_project: &Path) -> Self {
        // The fixture reaches the binding's cell stub through the test-only
        // seam; a shipping node does not expose it.
        let mut child = cello_command(app_project, [("CELLO_TEST_WAIT", "1")])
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
        // Drain stdout so a chatty child can never block on a full pipe.
        // Stderr is collected line by line: it carries the node's announce
        // lines, the only channel to its bound addresses now that the node
        // is non-dumpable (patch 0053).
        std::thread::spawn(move || {
            let mut sink = Vec::new();
            let _ = stdout.read_to_end(&mut sink);
        });
        let announced_lines: Arc<Mutex<Vec<String>>> = Arc::default();
        forward_announce(stderr, Arc::clone(&announced_lines));
        // The kill-on-drop guard exists before the readiness poll, so a
        // boot timeout or an early child exit cannot leak the server.
        let mut node = Self {
            child,
            public: String::new(),
            internal: String::new(),
        };
        // Readiness is the announced public address answering with the app
        // loaded. The port is ephemeral (`--port 0`): the announce line is
        // the node's own report of where it bound, so no probe-then-bind
        // race can hand the test another test's node.
        node.public = poll_until("boot", Duration::from_secs(120), || {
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
            Some(public)
        });
        node.internal = poll_until("internal announce", Duration::from_secs(10), || {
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

fn request_timeout(
    addr: &str,
    method: &str,
    path: &str,
    timeout: Duration,
) -> Result<(u16, String), String> {
    let mut stream = TcpStream::connect(addr).map_err(|error| format!("connect: {error}"))?;
    stream
        .set_read_timeout(Some(timeout))
        .map_err(|error| format!("timeout: {error}"))?;
    let wire = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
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

fn get(addr: &str, path: &str) -> Result<(u16, String), String> {
    request_timeout(addr, "GET", path, Duration::from_secs(60))
}

/// Readiness probe with a short timeout: a bound-but-not-ready node holds
/// connections open, so a long read would eat the boot deadline.
fn probe(addr: &str, path: &str) -> bool {
    matches!(
        request_timeout(addr, "GET", path, Duration::from_secs(2)),
        Ok((200, _))
    )
}

fn get_json(node: &TestNode, path: &str) -> Value {
    let (status, body) = get(&node.public, path).expect("public GET");
    assert_eq!(status, 200, "GET {path}: {body}");
    serde_json::from_str(&body).expect("JSON body")
}

/// One `cello d1` invocation against the running dev node, as a consumer
/// like Noite would run it: the binary under test, the project's local
/// state, and the same flags a fleet caller passes.
fn d1(project: &Path, arguments: &[&str]) -> std::process::Output {
    let mut command = cello_command(project, NO_EXTRA_ENV);
    command.current_dir(project).arg("d1").args(arguments);
    command.output().expect("run cello d1")
}

fn d1_ok(project: &Path, arguments: &[&str]) -> std::process::Output {
    let output = d1(project, arguments);
    assert!(
        output.status.success(),
        "cello d1 {arguments:?} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

fn d1_size(project: &Path, database: &str) -> Value {
    let output = d1_ok(project, &["size", database, "--local", "--json"]);
    serde_json::from_slice(&output.stdout).expect("size JSON")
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

#[test]
fn d1_export_is_operator_only() {
    let dir = tempfile::Builder::new()
        .prefix("cello-d1-export-gate-")
        .tempdir()
        .expect("tempdir");
    let app_project = dir.path().join("app");
    copy_dir(&fixture_dir().join("app"), &app_project);
    let node = TestNode::boot(&app_project);

    // Seed rows so a refusal cannot be mistaken for an empty database.
    let seed = get_json(&node, "/seed");
    assert_eq!(seed["ok"], true, "{seed}");

    // The binding's own surface keeps working: the RPC allowlist permits
    // exactly what the binding uses, and the fetch gate leaves the query
    // branch alone.
    let binding = get_json(&node, "/binding-ok");
    assert_eq!(binding["ok"], true, "{binding}");
    assert_eq!(binding["result"]["first"], "one", "{binding}");
    assert_eq!(
        binding["result"]["batchCounts"],
        serde_json::json!([1, 1]),
        "{binding}"
    );

    let query = get_json(&node, "/fetch-query");
    assert_eq!(query["ok"], true, "{query}");
    assert_eq!(query["result"]["status"], 200, "{query}");
    assert_eq!(
        query["result"]["rows"],
        serde_json::json!([["one"]]),
        "{query}"
    );

    // Stub RPC export is refused: the method is not on the D1 allowlist.
    let rpc = get_json(&node, "/rpc-export");
    assert_eq!(rpc["ok"], true, "{rpc}");
    assert_eq!(rpc["result"]["threw"], true, "{rpc}");
    assert!(
        rpc["result"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("is not a function"),
        "{rpc}"
    );

    // A crafted stub.fetch() export is refused: the request carries no
    // operator-ingress marker.
    let fetched = get_json(&node, "/fetch-export");
    assert_eq!(fetched["ok"], true, "{fetched}");
    assert_eq!(fetched["result"]["status"], 403, "{fetched}");
    assert!(
        fetched["result"]["body"]
            .as_str()
            .unwrap_or_default()
            .contains("operator"),
        "{fetched}"
    );

    // The same gate covers the quota reading: stub RPC has no size method
    // and a crafted stub.fetch() size carries no operator marker.
    let rpc_size = get_json(&node, "/rpc-size");
    assert_eq!(rpc_size["ok"], true, "{rpc_size}");
    assert_eq!(rpc_size["result"]["threw"], true, "{rpc_size}");
    assert!(
        rpc_size["result"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("is not a function"),
        "{rpc_size}"
    );

    let fetch_size = get_json(&node, "/fetch-size");
    assert_eq!(fetch_size["ok"], true, "{fetch_size}");
    assert_eq!(fetch_size["result"]["status"], 403, "{fetch_size}");
    assert!(
        fetch_size["result"]["body"]
            .as_str()
            .unwrap_or_default()
            .contains("operator"),
        "{fetch_size}"
    );

    // A forged operator init key gains nothing: the Request constructor
    // honors no such key, and the dispatch builds a fresh server-side
    // Request that carries no membership.
    let forged = get_json(&node, "/fetch-forged-operator");
    assert_eq!(forged["ok"], true, "{forged}");
    assert_eq!(forged["result"]["status"], 403, "{forged}");
    assert!(
        forged["result"]["body"]
            .as_str()
            .unwrap_or_default()
            .contains("operator"),
        "{forged}"
    );

    // Hardening: migration over stub RPC and stub.fetch refuses the same way.
    let migrate_rpc = get_json(&node, "/rpc-migrate");
    assert_eq!(migrate_rpc["ok"], true, "{migrate_rpc}");
    assert_eq!(migrate_rpc["result"]["threw"], true, "{migrate_rpc}");

    let migrate_fetch = get_json(&node, "/fetch-migrate");
    assert_eq!(migrate_fetch["ok"], true, "{migrate_fetch}");
    assert_eq!(migrate_fetch["result"]["status"], 403, "{migrate_fetch}");

    // Hardening: exec with rows over stub.fetch refuses; the Worker binding's
    // exec() never asks for rows.
    let exec_rows = get_json(&node, "/fetch-exec-rows");
    assert_eq!(exec_rows["ok"], true, "{exec_rows}");
    assert_eq!(exec_rows["result"]["status"], 403, "{exec_rows}");

    // The KV binding keeps working over RPC while every fetch op refuses:
    // the fetch surface is the operator's alone.
    let kv_ok = get_json(&node, "/kv-binding-ok");
    assert_eq!(kv_ok["ok"], true, "{kv_ok}");
    assert_eq!(kv_ok["result"]["value"], "gate-value", "{kv_ok}");
    assert_eq!(kv_ok["result"]["metaValue"], "gate-value", "{kv_ok}");
    assert!(kv_ok["result"]["gone"].is_null(), "{kv_ok}");
    assert_eq!(
        kv_ok["result"]["names"],
        serde_json::json!(["gate-key"]),
        "{kv_ok}"
    );
    assert_eq!(kv_ok["result"]["complete"], true, "{kv_ok}");

    let kv = get_json(&node, "/kv-gate");
    assert_eq!(kv["ok"], true, "{kv}");
    for op in ["put", "get", "info", "delete", "list", "put-base64"] {
        assert_eq!(kv["result"][op]["status"], 403, "{kv} {op}");
        assert!(
            kv["result"][op]["body"]
                .as_str()
                .unwrap_or_default()
                .contains("operator"),
            "{kv} {op}"
        );
    }

    // Inherited op names must not resolve through the operator lookup:
    // they fall through to "unknown operation" instead of 403ing with a
    // leaked native function in the message. A JSON null body parses
    // without throwing and answers 400, not 500.
    let proto = get_json(&node, "/kv-gate-proto");
    assert_eq!(proto["ok"], true, "{proto}");
    for op in ["constructorOp", "toStringOp", "protoOp"] {
        assert_eq!(proto["result"][op]["status"], 400, "{proto} {op}");
        let body = proto["result"][op]["body"].as_str().unwrap_or_default();
        assert!(body.contains("unknown operation"), "{proto} {op}");
        assert!(
            !body.contains("native code") && !body.contains("function Object"),
            "{proto} {op}"
        );
    }
    assert_eq!(proto["result"]["nullBody"]["status"], 400, "{proto}");
    assert!(
        proto["result"]["nullBody"]["body"]
            .as_str()
            .unwrap_or_default()
            .contains("invalid request body"),
        "{proto}"
    );

    // The Queue fetch has no lookup table, but a JSON null body still
    // reaches past the parse: it answers 400 from inside the handler.
    let queue_null = get_json(&node, "/queue-gate-null");
    assert_eq!(queue_null["ok"], true, "{queue_null}");
    assert_eq!(queue_null["result"]["status"], 400, "{queue_null}");

    // Stub RPC on the KV scope refuses the internal cell methods the D1
    // allowlist shape refuses: sweep and metrics run as direct calls
    // inside the cell, never over RPC.
    let kv_rpc = get_json(&node, "/kv-rpc-gate");
    assert_eq!(kv_rpc["ok"], true, "{kv_rpc}");
    for method in ["sweep", "metrics"] {
        assert_eq!(kv_rpc["result"][method]["threw"], true, "{kv_rpc} {method}");
        assert!(
            kv_rpc["result"][method]["message"]
                .as_str()
                .unwrap_or_default()
                .contains("is not a function"),
            "{kv_rpc} {method}"
        );
    }

    // The Queue binding sends while every operator fetch op refuses.
    let queue_ok = get_json(&node, "/queue-binding-ok");
    assert_eq!(queue_ok["ok"], true, "{queue_ok}");
    assert_eq!(queue_ok["result"]["sent"], true, "{queue_ok}");
    assert_eq!(queue_ok["result"]["backlog"], 3, "{queue_ok}");

    let queue = get_json(&node, "/queue-gate");
    assert_eq!(queue["ok"], true, "{queue}");
    for op in ["info", "purge", "pause", "resume", "peek", "redrive"] {
        assert_eq!(queue["result"][op]["status"], 403, "{queue} {op}");
        assert!(
            queue["result"][op]["body"]
                .as_str()
                .unwrap_or_default()
                .contains("operator"),
            "{queue} {op}"
        );
    }

    // Stub RPC on the Queue scope refuses the operator cell methods and
    // the DLQ accept alike: the accept rides the `__queue_dlq_forward`
    // host op, never stub RPC, so even the reviewer's forged batch
    // (forged id, forged dead-letter source, lying size) refuses before
    // validation. Direct `__queueSend` validates every entry cell-side.
    let queue_rpc = get_json(&node, "/queue-rpc-gate");
    assert_eq!(queue_rpc["ok"], true, "{queue_rpc}");
    for method in [
        "purge",
        "peek",
        "setPaused",
        "redrive",
        "dlqAccept",
        "dlqForge",
    ] {
        assert_eq!(
            queue_rpc["result"][method]["threw"], true,
            "{queue_rpc} {method}"
        );
        assert!(
            queue_rpc["result"][method]["message"]
                .as_str()
                .unwrap_or_default()
                .contains("is not a function"),
            "{queue_rpc} {method}"
        );
    }
    for (method, fragment) in [
        ("sendSizeLie", "byte length"),
        ("sendBadType", "contentType"),
        ("sendOversize", "at most"),
        ("sendBadDelay", "delaySeconds"),
    ] {
        assert_eq!(
            queue_rpc["result"][method]["threw"], true,
            "{queue_rpc} {method}"
        );
        assert!(
            queue_rpc["result"][method]["message"]
                .as_str()
                .unwrap_or_default()
                .contains(fragment),
            "{queue_rpc} {method}"
        );
    }
    // A well-formed direct send still lands: the cell validates entries,
    // it does not block the method.
    assert_eq!(
        queue_rpc["result"]["sendDirectOk"]["threw"], false,
        "{queue_rpc}"
    );

    // Host-driven settlement and the refusal release stay open: a body with
    // no lease 409s instead of 403ing, on both routes.
    let settle = get_json(&node, "/queue-settle-open");
    assert_eq!(settle["ok"], true, "{settle}");
    assert_eq!(settle["result"]["status"], 409, "{settle}");
    assert_eq!(settle["result"]["refuseStatus"], 409, "{settle}");
}

/// `d1-size/v1` end to end: the signed operator path measures, grows and
/// shrinks with the application's pages, a cold owner resumes the exact
/// database before answering, the unauthenticated entrance refuses, and a
/// never-materialized identity answers the explicit zero without a node (so
/// the read never creates what it measures).
#[test]
fn d1_size_is_signed_and_survives_a_cold_owner_resume() {
    let dir = tempfile::Builder::new()
        .prefix("cello-d1-size-")
        .tempdir()
        .expect("tempdir");
    let app_project = dir.path().join("app");
    copy_dir(&fixture_dir().join("app"), &app_project);

    // Boot once to seed the bound database, then measure it.
    let node = TestNode::boot(&app_project);
    let seed = get_json(&node, "/seed");
    assert_eq!(seed["ok"], true, "{seed}");

    let empty = d1_size(&app_project, "gate-db");
    assert_eq!(empty["version"], 1, "{empty}");
    assert_eq!(empty["materialized"], true, "{empty}");
    let empty_bytes = empty["bytes"].as_u64().expect("bytes");
    assert!(
        empty_bytes >= 4096,
        "a measured empty database is its schema page: {empty}"
    );

    // The signed route is the only way in: an unsigned `/runtime/<scope>`
    // POST is refused by the fleet HMAC gate before any cell dispatch.
    let scope = d1_cell_scope("gate-db");
    let (status, body) = request_timeout(
        &node.internal,
        "POST",
        &format!("/runtime/{scope}"),
        Duration::from_secs(10),
    )
    .expect("unsigned internal POST");
    assert_eq!(status, 401, "{body}");
    assert!(
        body.contains("peer authentication failed"),
        "the unsigned probe must be refused by peer auth: {body}"
    );

    // Growth: the rows the application writes are the rows the operator
    // measures. The statement rides the ordinary CLI path, so the read is
    // proven on the same signed route.
    d1_ok(
        &app_project,
        &[
            "execute",
            "gate-db",
            "--local",
            "--command",
            "INSERT INTO gate (v) SELECT hex(randomblob(200)) FROM \
             (WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < 300) \
              SELECT i FROM n)",
        ],
    );
    let grown = d1_size(&app_project, "gate-db");
    let grown_bytes = grown["bytes"].as_u64().expect("bytes");
    assert!(
        grown_bytes > empty_bytes,
        "writing 300 rows must grow the reading: {grown} (was {empty_bytes})"
    );

    // Shrink: freed pages return to the freelist and leave the count.
    d1_ok(
        &app_project,
        &[
            "execute",
            "gate-db",
            "--local",
            "--command",
            "DELETE FROM gate",
        ],
    );
    let shrunk = d1_size(&app_project, "gate-db");
    let shrunk_bytes = shrunk["bytes"].as_u64().expect("bytes");
    assert!(
        shrunk_bytes < grown_bytes,
        "deleting the rows must shrink the reading: {shrunk} (was {grown_bytes})"
    );
    assert!(
        shrunk_bytes >= 4096,
        "the schema page never leaves: {shrunk}"
    );

    // A kill leaves the bucket (the dev object store) behind but the node's
    // local data directory is removed, so the next boot must rebuild the
    // cell from its durable lineage rather than reopen a local image.
    drop(node);
    std::fs::remove_dir_all(app_project.join(".cello/dev/runtime"))
        .expect("remove local runtime state");
    let resumed_node = TestNode::boot(&app_project);
    let resumed = d1_size(&app_project, "gate-db");
    assert_eq!(
        resumed["bytes"].as_u64().expect("bytes"),
        shrunk_bytes,
        "a cold owner must resume the same database before measuring: {resumed}"
    );
    assert_eq!(resumed["materialized"], true, "{resumed}");

    // With no node running, a never-materialized identity still answers --
    // and only because the bucket proves it was never claimed.
    drop(resumed_node);
    let unused = d1_size(&app_project, "never-used-db");
    assert_eq!(unused["version"], 1, "{unused}");
    assert_eq!(unused["bytes"], 0, "{unused}");
    assert_eq!(unused["materialized"], false, "{unused}");
}
