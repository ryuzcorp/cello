// The operator data-plane admin API, against a real bucket-backed dev
// node: every D1, KV, R2, and cell-listing operation, the operator-token
// refusal, the public-listener scoping, the batch and object size caps,
// and the SQL error mapping. A black-box runner, not node code: it boots
// the binary, copies fixtures, and polls HTTP with wall-clock deadlines.
// The dev node runs the supervisor's storage topology (`--bucket
// cello-dev` with `CELLO_INTERNAL_DEV_STORE`), because the size guard,
// R2, and the cell listing read the fleet store a bucketless dev node
// does not have.
#![allow(clippy::disallowed_methods)]

mod common;

use common::{announced, cello_command, forward_announce};
use serde_json::Value;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const TOKEN: &str = "data-admin-test-token";
const DB: &str = "admindb";
const NAMESPACE: &str = "adminkv";
const BUCKET: &str = "adminr2";

fn fixture_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/data-admin/app")
        .canonicalize()
        .expect("fixture exists")
}

fn copy_dir(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).expect("create fixture dir");
    for file in ["wrangler.json", "worker.js"] {
        std::fs::copy(src.join(file), dst.join(file)).expect("copy fixture");
    }
}

/// A booted bucket-backed `cello dev` and its addresses. Kills the child
/// on drop, so a failing assertion cannot leak a server onto its port.
struct TestNode {
    child: Child,
    public: String,
    internal: String,
    _dir: tempfile::TempDir,
}

impl TestNode {
    fn boot_extra(extra: &[(&str, &str)]) -> Self {
        let dir = tempfile::Builder::new()
            .prefix("cello-data-admin-")
            .tempdir()
            .expect("tempdir");
        let app_project = dir.path().join("app");
        copy_dir(&fixture_dir(), &app_project);
        // The dev supervisor owns the node's store: it deploys the project
        // into project-local state and boots the child node bucket-backed,
        // so the size guard, R2, and the cell listing read a real store.
        // No --state override: the CLI resolves the same project-local
        // state for its `--local` calls below.
        let mut env: Vec<(String, String)> = vec![
            ("CELLO_OPERATOR_TOKEN".to_string(), TOKEN.to_string()),
            ("CELLO_NODE".to_string(), "data-admin-test".to_string()),
        ];
        for (name, value) in extra {
            env.push((name.to_string(), value.to_string()));
        }
        let mut child = cello_command(&app_project, env)
            .arg("dev")
            .arg(&app_project)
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
            _dir: dir,
        };
        let mut announced_once = false;
        node.public = poll_until("boot", Duration::from_secs(180), &announced_lines, || {
            if let Some(status) = node.child.try_wait().expect("poll child") {
                panic!(
                    "cello dev exited during boot: {status}: {}",
                    announced_lines.lock().expect("announce lock").join("\n")
                );
            }
            let public = announced(&announced_lines, "cello listening on ")?;
            if !announced_once {
                announced_once = true;
                eprintln!("boot: announced {public}, waiting for /health");
            }
            if !probe(&public, "/health") {
                return None;
            }
            Some(public)
        });
        node.internal = poll_until(
            "internal announce",
            Duration::from_secs(30),
            &announced_lines,
            || announced(&announced_lines, "cello internal listening on "),
        );
        node
    }

    fn boot() -> Self {
        Self::boot_extra(&[])
    }
}

impl Drop for TestNode {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn poll_until(
    name: &str,
    deadline: Duration,
    announced_lines: &Mutex<Vec<String>>,
    mut condition: impl FnMut() -> Option<String>,
) -> String {
    let start = Instant::now();
    let mut iterations = 0_u64;
    loop {
        if let Some(done) = condition() {
            eprintln!(
                "poll_until {name}: met after {}s",
                start.elapsed().as_secs()
            );
            return done;
        }
        iterations += 1;
        if iterations.is_multiple_of(50) {
            eprintln!(
                "poll_until {name}: still waiting after {}s",
                start.elapsed().as_secs()
            );
        }
        if start.elapsed() > deadline {
            panic!(
                "{name}: condition unmet within the deadline; captured {} lines: {}",
                announced_lines.lock().expect("announce lock").len(),
                announced_lines.lock().expect("announce lock").join("\n")
            );
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("test runtime")
}

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(150))
        .build()
        .expect("HTTP client")
}

async fn admin(
    node: &TestNode,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: Option<Value>,
) -> reqwest::Response {
    let url = format!("http://{}{path}", node.internal);
    let mut request = client().request(method.parse().expect("method"), &url);
    if let Some(token) = token {
        request = request.bearer_auth(token);
    }
    if let Some(body) = body {
        request = request.json(&body);
    }
    request.send().await.expect("admin request")
}

/// Send a hand-built request. The future is built inside the async body so
/// nothing executes before the runtime enters context: `send()` runs its
/// timeout setup eagerly, and building that future outside `block_on` panics.
async fn send(request: reqwest::RequestBuilder) -> reqwest::Response {
    request.send().await.expect("admin request")
}

async fn admin_json(
    node: &TestNode,
    method: &str,
    path: &str,
    body: Option<Value>,
) -> (u16, Value) {
    let response = admin(node, method, path, Some(TOKEN), body).await;
    let status = response.status().as_u16();
    let text = response.text().await.expect("response body");
    let json: Value = serde_json::from_str(&text)
        .unwrap_or_else(|_| panic!("{method} {path} -> {status}: non-JSON body {text:?}"));
    (status, json)
}

fn probe(addr: &str, path: &str) -> bool {
    // Bounded on every socket operation: the node announces its port when
    // the socket binds, which can precede readiness by a long way on a
    // loaded machine. An unbounded `connect` here would hang past the
    // boot deadline instead of polling until it.
    let addr: std::net::SocketAddr = match addr.parse() {
        Ok(addr) => addr,
        Err(_) => return false,
    };
    let mut stream = match TcpStream::connect_timeout(&addr, Duration::from_secs(2)) {
        Ok(stream) => stream,
        Err(_) => return false,
    };
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(2)));
    let wire = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    if stream.write_all(wire.as_bytes()).is_err() {
        return false;
    }
    let mut raw = Vec::new();
    if stream.read_to_end(&mut raw).is_err() {
        return false;
    }
    raw.starts_with(b"HTTP/1.1 200")
}

fn d1_local(project: &Path, arguments: &[&str]) -> std::process::Output {
    let mut command = cello_command(project, [("CELLO_OPERATOR_TOKEN", TOKEN)]);
    command
        .current_dir(project)
        .arg("d1")
        .args(arguments)
        .output()
        .expect("run cello d1")
}

#[test]
fn admin_auth_and_listener_scope() {
    let node = TestNode::boot();
    eprintln!("auth test: booted");
    let rt = runtime();

    // No token: refused before any routing.
    let denied = rt.block_on(admin(
        &node,
        "GET",
        "/_cello/admin/v1/kv/info?namespace=x",
        None,
        None,
    ));
    assert_eq!(denied.status().as_u16(), 401);
    // Wrong token: refused the same way.
    let denied = rt.block_on(admin(
        &node,
        "GET",
        "/_cello/admin/v1/kv/info?namespace=x",
        Some("wrong"),
        None,
    ));
    assert_eq!(denied.status().as_u16(), 401);
    // Right token: served.
    let (status, _) = rt.block_on(admin_json(
        &node,
        "GET",
        "/_cello/admin/v1/kv/info?namespace=x",
        None,
    ));
    assert_eq!(status, 200);
    // Unknown admin path: not found, not routed elsewhere.
    let (status, _) = rt.block_on(admin_json(&node, "GET", "/_cello/admin/v1/nope", None));
    assert_eq!(status, 404);
    // Wrong method on a GET route: refused.
    let response = rt.block_on(admin(
        &node,
        "POST",
        "/_cello/admin/v1/cells",
        Some(TOKEN),
        None,
    ));
    assert_eq!(response.status().as_u16(), 405);
    // Wrong method on a POST route: refused.
    let response = rt.block_on(admin(
        &node,
        "GET",
        "/_cello/admin/v1/kv/get",
        Some(TOKEN),
        None,
    ));
    assert_eq!(response.status().as_u16(), 405);
    // The public listener does not serve the admin surface: the path
    // falls through to the Worker, whose marker proves it never reached
    // the internal handler.
    let public = format!("http://{}/_cello/admin/v1/cells", node.public);
    let response = rt.block_on(send(client().get(&public)));
    assert_eq!(response.status().as_u16(), 404);
    let text = rt.block_on(response.text()).unwrap_or_default();
    assert!(text.contains("\"worker\""), "{text}");
}

#[test]
fn admin_d1_crud_and_errors() {
    let node = TestNode::boot();
    let rt = runtime();

    // A quota read must not create the thing it measures.
    let (status, size) = rt.block_on(admin_json(
        &node,
        "GET",
        &format!("/_cello/admin/v1/d1/size?database_id={DB}"),
        None,
    ));
    assert_eq!(status, 200, "{size}");
    assert_eq!(size["materialized"], false, "{size}");
    assert_eq!(size["bytes"], 0, "{size}");

    // SQL errors map the way the cell maps them.
    let (status, error) = rt.block_on(admin_json(
        &node,
        "POST",
        "/_cello/admin/v1/d1/execute",
        Some(serde_json::json!({"database_id": DB, "sql": "SELECT * FROM missing"})),
    ));
    assert_eq!(status, 400, "{error}");
    assert!(
        error["error"]
            .as_str()
            .unwrap_or_default()
            .contains("no such table: missing"),
        "{error}"
    );

    // Missing fields refuse before any dispatch.
    let (status, _) = rt.block_on(admin_json(
        &node,
        "POST",
        "/_cello/admin/v1/d1/execute",
        Some(serde_json::json!({"database_id": DB})),
    ));
    assert_eq!(status, 400);

    // A document past the size cap is refused on its Content-Length
    // before a byte is read. Whether the uploading client still receives
    // the 413 or only sees a reset write depends on how much of the body
    // the kernel buffered before the close, so both count as a refusal;
    // either way the batch never reaches a cell: the database stays
    // unmaterialized while the node keeps serving.
    let padding = "x".repeat(cello::data_admin::BATCH_MAX_BYTES);
    let oversized =
        format!("{{\"database_id\":\"{DB}\",\"statements\":[{{\"sql\":\"SELECT '{padding}'\"}}]}}");
    assert!(oversized.len() > cello::data_admin::BATCH_MAX_BYTES);
    let refused = rt.block_on(async {
        client()
            .post(format!("http://{}/_cello/admin/v1/d1/batch", node.internal))
            .bearer_auth(TOKEN)
            .header("content-type", "application/json")
            .body(oversized)
            .send()
            .await
    });
    assert!(
        refused
            .as_ref()
            .map_or(true, |response| response.status() == 413),
        "oversized batch was not refused: {refused:?}"
    );
    // The refusal happened before any dispatch: the failed execute above
    // already materialized the cell identity, but no user table exists
    // (the engine's own `_cf_*` bookkeeping tables do).
    let (status, query) = rt.block_on(admin_json(
        &node,
        "POST",
        "/_cello/admin/v1/d1/query",
        Some(serde_json::json!({
            "database_id": DB,
            "sql": "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE '\\_%' ESCAPE '\\'",
        })),
    ));
    assert_eq!(status, 200, "{query}");
    assert_eq!(query["rows"], serde_json::json!([]), "{query}");

    let (status, _) = rt.block_on(admin_json(
        &node,
        "POST",
        "/_cello/admin/v1/d1/execute",
        Some(serde_json::json!({
            "database_id": DB,
            "sql": "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)",
        })),
    ));
    assert_eq!(status, 200);

    // Batch with bind params, answered one result per statement.
    let (status, batch) = rt.block_on(admin_json(
        &node,
        "POST",
        "/_cello/admin/v1/d1/batch",
        Some(serde_json::json!({
            "database_id": DB,
            "statements": [
                {"sql": "INSERT INTO t (id, v) VALUES (?, ?)", "params": [1, "one"]},
                {"sql": "INSERT INTO t (id, v) VALUES (?, ?)", "params": [2, "two"]},
            ],
        })),
    ));
    assert_eq!(status, 200, "{batch}");
    assert_eq!(batch.as_array().map(Vec::len), Some(2), "{batch}");

    // A single statement's rows.
    let (status, query) = rt.block_on(admin_json(
        &node,
        "POST",
        "/_cello/admin/v1/d1/query",
        Some(serde_json::json!({
            "database_id": DB,
            "sql": "SELECT v FROM t WHERE id = ?",
            "params": [1],
        })),
    ));
    assert_eq!(status, 200, "{query}");
    assert_eq!(query["rows"], serde_json::json!([["one"]]), "{query}");

    // Batch structural refusals name the statement.
    let (status, error) = rt.block_on(admin_json(
        &node,
        "POST",
        "/_cello/admin/v1/d1/batch",
        Some(serde_json::json!({"database_id": DB, "statements": [{"params": []}]})),
    ));
    assert_eq!(status, 400, "{error}");

    // The catalog names the table and its SQL.
    let (status, schema) = rt.block_on(admin_json(
        &node,
        "GET",
        &format!("/_cello/admin/v1/d1/schema?database_id={DB}"),
        None,
    ));
    assert_eq!(status, 200, "{schema}");
    let tables: Vec<&str> = schema["entries"]
        .as_array()
        .map(|entries| {
            entries
                .iter()
                .filter(|entry| entry["type"] == "table")
                .filter_map(|entry| entry["name"].as_str())
                .collect()
        })
        .unwrap_or_default();
    assert!(tables.contains(&"t"), "{schema}");

    // The dump carries the table beside its rows.
    let (status, export) = rt.block_on(admin_json(
        &node,
        "POST",
        "/_cello/admin/v1/d1/export",
        Some(serde_json::json!({"database_id": DB})),
    ));
    assert_eq!(status, 200, "{export}");
    let sql = export["sql"].as_str().unwrap_or_default();
    assert!(sql.contains("CREATE TABLE t"), "{sql:?}");
    assert!(sql.contains("one"), "{sql:?}");

    // Migration flow: pending names what the ledger lacks, apply records.
    let (status, pending) = rt.block_on(admin_json(
        &node,
        "POST",
        "/_cello/admin/v1/d1/migrations/pending",
        Some(serde_json::json!({"database_id": DB, "names": ["0001_init.sql"]})),
    ));
    assert_eq!(status, 200, "{pending}");
    assert_eq!(
        pending["pending"],
        serde_json::json!(["0001_init.sql"]),
        "{pending}"
    );
    let (status, applied) = rt.block_on(admin_json(
        &node,
        "POST",
        "/_cello/admin/v1/d1/migrations/apply",
        Some(serde_json::json!({
            "database_id": DB,
            "migrations": [{"name": "0001_init.sql", "sql": "CREATE TABLE m (x TEXT)"}],
        })),
    ));
    assert_eq!(status, 200, "{applied}");
    assert_eq!(
        applied["applied"],
        serde_json::json!(["0001_init.sql"]),
        "{applied}"
    );
    let (status, pending) = rt.block_on(admin_json(
        &node,
        "POST",
        "/_cello/admin/v1/d1/migrations/pending",
        Some(serde_json::json!({"database_id": DB, "names": ["0001_init.sql"]})),
    ));
    assert_eq!(status, 200, "{pending}");
    assert_eq!(pending["pending"], serde_json::json!([]), "{pending}");
    // A table name that is not a plain identifier never reaches SQL.
    let (status, _) = rt.block_on(admin_json(
        &node,
        "POST",
        "/_cello/admin/v1/d1/migrations/pending",
        Some(serde_json::json!({"database_id": DB, "names": [], "table": "m; DROP TABLE t; --"})),
    ));
    assert_eq!(status, 400);

    // The database is materialized now, and the quota reads its bytes.
    let (status, size) = rt.block_on(admin_json(
        &node,
        "GET",
        &format!("/_cello/admin/v1/d1/size?database_id={DB}"),
        None,
    ));
    assert_eq!(status, 200, "{size}");
    assert_eq!(size["materialized"], true, "{size}");
    assert!(size["bytes"].as_u64().unwrap_or(0) > 0, "{size}");
}

#[test]
fn admin_d1_matches_cli() {
    let node = TestNode::boot();
    let rt = runtime();
    let project = node._dir.path().join("app");

    // What the admin API writes, the CLI reads back: one cell, two callers.
    let (status, _) = rt.block_on(admin_json(
        &node,
        "POST",
        "/_cello/admin/v1/d1/execute",
        Some(serde_json::json!({
            "database_id": DB,
            "sql": "CREATE TABLE cli (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO cli VALUES (7, 'seven')",
        })),
    ));
    assert_eq!(status, 200);

    let output = d1_local(
        &project,
        &[
            "execute",
            DB,
            "--local",
            "--json",
            "--command",
            "SELECT v FROM cli WHERE id = 7",
        ],
    );
    assert!(
        output.status.success(),
        "cello d1 failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).expect("CLI stdout");
    assert!(stdout.contains("seven"), "{stdout:?}");
}

#[test]
fn admin_kv_ops() {
    let node = TestNode::boot();
    let rt = runtime();

    // Small values cross inline; metadata rides beside them as text.
    let (status, _) = rt.block_on(admin_json(
        &node,
        "POST",
        "/_cello/admin/v1/kv/put",
        Some(serde_json::json!({
            "namespace": NAMESPACE,
            "key": "greeting",
            "value_base64": "aGk=",
            "metadata": {"lang": "en"},
        })),
    ));
    assert_eq!(status, 200);
    let (status, got) = rt.block_on(admin_json(
        &node,
        "POST",
        "/_cello/admin/v1/kv/get",
        Some(serde_json::json!({"namespace": NAMESPACE, "key": "greeting"})),
    ));
    assert_eq!(status, 200, "{got}");
    assert_eq!(got["found"], true, "{got}");
    assert_eq!(got["value"], serde_json::json!([104, 105]), "{got}");
    assert_eq!(
        got["metadata"],
        serde_json::json!("{\"lang\":\"en\"}"),
        "{got}"
    );

    // Invalid base64 refuses before any dispatch.
    let (status, _) = rt.block_on(admin_json(
        &node,
        "POST",
        "/_cello/admin/v1/kv/put",
        Some(serde_json::json!({
            "namespace": NAMESPACE,
            "key": "bad",
            "value_base64": "!!!",
        })),
    ));
    assert_eq!(status, 400);

    // Past the inline threshold the value crosses as base64 with its
    // encoding named, like the CLI's put-base64 wire form.
    let big: Vec<u8> = (0..=255u8).cycle().take(2 << 20).collect();
    let (status, _) = rt.block_on(admin_json(
        &node,
        "POST",
        "/_cello/admin/v1/kv/put",
        Some(serde_json::json!({
            "namespace": NAMESPACE,
            "key": "big",
            "value_base64": cello::data_admin::encode_base64(&big),
        })),
    ));
    assert_eq!(status, 200);
    let (status, got) = rt.block_on(admin_json(
        &node,
        "POST",
        "/_cello/admin/v1/kv/get",
        Some(serde_json::json!({"namespace": NAMESPACE, "key": "big"})),
    ));
    assert_eq!(status, 200, "{got}");
    assert_eq!(got["valueEncoding"], "base64", "{got}");
    let decoded = cello::data_admin::decode_base64(got["value"].as_str().expect("base64 value"))
        .expect("decodable value");
    assert_eq!(decoded, big);

    // A missing key is found:false, not an error.
    let (status, got) = rt.block_on(admin_json(
        &node,
        "POST",
        "/_cello/admin/v1/kv/get",
        Some(serde_json::json!({"namespace": NAMESPACE, "key": "absent"})),
    ));
    assert_eq!(status, 200, "{got}");
    assert_eq!(got["found"], false, "{got}");

    // Listing pages with the caller's prefix; an unbounded limit is
    // clamped to the namespace ceiling rather than refused.
    let (status, page) = rt.block_on(admin_json(
        &node,
        "POST",
        "/_cello/admin/v1/kv/list",
        Some(serde_json::json!({
            "namespace": NAMESPACE,
            "prefix": "greet",
            "limit": 999_999_999,
        })),
    ));
    assert_eq!(status, 200, "{page}");
    let names: Vec<&str> = page["keys"]
        .as_array()
        .map(|keys| keys.iter().filter_map(|key| key["name"].as_str()).collect())
        .unwrap_or_default();
    assert_eq!(names, vec!["greeting"], "{page}");

    // Namespace-wide counts.
    let (status, info) = rt.block_on(admin_json(
        &node,
        "GET",
        &format!("/_cello/admin/v1/kv/info?namespace={NAMESPACE}"),
        None,
    ));
    assert_eq!(status, 200, "{info}");
    assert!(info["live"].as_i64().unwrap_or(-1) >= 2, "{info}");

    // Bulk entry points move many keys; delete removes them all.
    let (status, bulk) = rt.block_on(admin_json(
        &node,
        "POST",
        "/_cello/admin/v1/kv/bulk-put",
        Some(serde_json::json!({
            "namespace": NAMESPACE,
            "entries": [
                {"key": "bulk-a", "value_base64": "YQ=="},
                {"key": "bulk-b", "value_base64": "Yg==", "metadata": {"n": 2}},
            ],
        })),
    ));
    assert_eq!(status, 200, "{bulk}");
    assert_eq!(bulk["wrote"], 2, "{bulk}");
    let (status, bulk) = rt.block_on(admin_json(
        &node,
        "POST",
        "/_cello/admin/v1/kv/bulk-delete",
        Some(serde_json::json!({"namespace": NAMESPACE, "keys": ["bulk-a", "bulk-b", "greeting", "big"]})),
    ));
    assert_eq!(status, 200, "{bulk}");
    assert_eq!(bulk["deleted"], 4, "{bulk}");
    let (status, got) = rt.block_on(admin_json(
        &node,
        "POST",
        "/_cello/admin/v1/kv/get",
        Some(serde_json::json!({"namespace": NAMESPACE, "key": "bulk-a"})),
    ));
    assert_eq!(status, 200, "{got}");
    assert_eq!(got["found"], false, "{got}");
    // An empty delete refuses: there is nothing to do, and the CLI
    // refuses it too.
    let (status, _) = rt.block_on(admin_json(
        &node,
        "POST",
        "/_cello/admin/v1/kv/delete",
        Some(serde_json::json!({"namespace": NAMESPACE, "keys": []})),
    ));
    assert_eq!(status, 400);
}

#[test]
fn admin_r2_ops() {
    let node = TestNode::boot();
    let rt = runtime();
    let body = b"hello r2, streamed back whole".to_vec();

    // Put carries metadata in headers; the body streams, never collected.
    let put = rt.block_on(send(
        client()
            .put(format!(
                "http://{}/_cello/admin/v1/r2/put?bucket={BUCKET}&key=hello.txt",
                node.internal
            ))
            .bearer_auth(TOKEN)
            .header("x-cello-r2-custom", r#"{"team":"field"}"#)
            .header("x-cello-r2-http", r#"{"contentType":"text/plain"}"#)
            .body(body.clone()),
    ));
    let put = put;
    let status = put.status().as_u16();
    let text = rt.block_on(put.text()).unwrap_or_default();
    assert_eq!(status, 200, "{text}");

    // Head answers the record in the binding's shape.
    let (status, head) = rt.block_on(admin_json(
        &node,
        "GET",
        &format!("/_cello/admin/v1/r2/head?bucket={BUCKET}&key=hello.txt"),
        None,
    ));
    assert_eq!(status, 200, "{head}");
    assert_eq!(head["key"], "hello.txt", "{head}");
    assert_eq!(head["size"], body.len() as u64, "{head}");
    assert_eq!(
        head["customMetadata"],
        serde_json::json!({"team": "field"}),
        "{head}"
    );
    assert_eq!(head["httpMetadata"]["contentType"], "text/plain", "{head}");

    // Get streams the exact bytes with their length and etag.
    let response = rt.block_on(send(
        client()
            .get(format!(
                "http://{}/_cello/admin/v1/r2/get?bucket={BUCKET}&key=hello.txt",
                node.internal
            ))
            .bearer_auth(TOKEN),
    ));
    let response = response;
    assert_eq!(response.status().as_u16(), 200);
    assert_eq!(
        response
            .headers()
            .get("content-length")
            .and_then(|value| value.to_str().ok()),
        Some(body.len().to_string()).as_deref(),
    );
    assert!(response.headers().contains_key("etag"));
    let bytes = rt.block_on(response.bytes()).expect("r2 body");
    assert_eq!(bytes.as_ref(), body.as_slice());

    // Custom metadata refuses non-strings before any byte moves.
    let put = rt.block_on(send(
        client()
            .put(format!(
                "http://{}/_cello/admin/v1/r2/put?bucket={BUCKET}&key=nope.txt",
                node.internal
            ))
            .bearer_auth(TOKEN)
            .header("x-cello-r2-custom", r#"{"n": 2}"#)
            .body("x"),
    ));
    assert_eq!(put.status().as_u16(), 400);

    // A second key under a shared prefix, then a delimited listing.
    let put = rt.block_on(send(
        client()
            .put(format!(
                "http://{}/_cello/admin/v1/r2/put?bucket={BUCKET}&key=dir/nested.txt",
                node.internal
            ))
            .bearer_auth(TOKEN)
            .body("nested"),
    ));
    assert_eq!(put.status().as_u16(), 200);
    let (status, page) = rt.block_on(admin_json(
        &node,
        "POST",
        "/_cello/admin/v1/r2/list",
        Some(serde_json::json!({"bucket": BUCKET, "delimiter": "/"})),
    ));
    assert_eq!(status, 200, "{page}");
    let keys: Vec<&str> = page["objects"]
        .as_array()
        .map(|objects| {
            objects
                .iter()
                .filter_map(|object| object["key"].as_str())
                .collect()
        })
        .unwrap_or_default();
    assert!(keys.contains(&"hello.txt"), "{page}");
    assert!(
        page["delimitedPrefixes"]
            .as_array()
            .map(|prefixes| prefixes.iter().any(|prefix| prefix == "dir/"))
            .unwrap_or(false),
        "{page}"
    );

    // Delete removes; a later head names the miss.
    let (status, deleted) = rt.block_on(admin_json(
        &node,
        "POST",
        "/_cello/admin/v1/r2/delete",
        Some(serde_json::json!({"bucket": BUCKET, "keys": ["hello.txt", "dir/nested.txt"]})),
    ));
    assert_eq!(status, 200, "{deleted}");
    assert_eq!(deleted["deleted"], 2, "{deleted}");
    let (status, miss) = rt.block_on(admin_json(
        &node,
        "GET",
        &format!("/_cello/admin/v1/r2/head?bucket={BUCKET}&key=hello.txt"),
        None,
    ));
    assert_eq!(status, 404, "{miss}");
    assert_eq!(miss["error"], "not_found", "{miss}");
    let (status, miss) = rt.block_on(admin_json(
        &node,
        "GET",
        &format!("/_cello/admin/v1/r2/get?bucket={BUCKET}&key=hello.txt"),
        None,
    ));
    assert_eq!(status, 404, "{miss}");
}

#[test]
fn admin_r2_put_size_cap() {
    // A node with a small ingress bound refuses an object past it: the
    // put's cap is the node's own, so operators cannot store what the
    // node would not serve.
    let node = TestNode::boot_extra(&[("CELLO_MAX_REQUEST_BODY_BYTES", "65536")]);
    let rt = runtime();
    let small = vec![b'a'; 1024];
    let put = rt.block_on(send(
        client()
            .put(format!(
                "http://{}/_cello/admin/v1/r2/put?bucket={BUCKET}&key=small.bin",
                node.internal
            ))
            .bearer_auth(TOKEN)
            .body(small),
    ));
    assert_eq!(put.status().as_u16(), 200);
    let large = vec![b'b'; 128 * 1024];
    let put = rt.block_on(send(
        client()
            .put(format!(
                "http://{}/_cello/admin/v1/r2/put?bucket={BUCKET}&key=large.bin",
                node.internal
            ))
            .bearer_auth(TOKEN)
            .body(large),
    ));
    assert_eq!(put.status().as_u16(), 413);
}

#[test]
fn admin_r2_put_aborted_upload_leaves_no_parts() {
    // A 10 MiB ingress bound with a 12 MiB chunked body: past 8 MiB the
    // server holds an open multipart upload, and the cap trips mid-body.
    // The upload is aborted, not dropped: the key stays absent, the parts
    // leave with it, and the node keeps serving.
    let node = TestNode::boot_extra(&[("CELLO_MAX_REQUEST_BODY_BYTES", "10485760")]);
    let rt = runtime();
    let big: Vec<u8> = (0..=255u8).cycle().take(12 << 20).collect();
    // Chunked: no Content-Length, so nothing is refused up front. The
    // running total trips the cap after the upload opened — the abort
    // path, not the upfront one.
    let chunks = big
        .chunks(1 << 20)
        .map(|chunk| Ok::<_, std::io::Error>(chunk.to_vec()))
        .collect::<Vec<_>>();
    let refused = rt.block_on(async {
        client()
            .put(format!(
                "http://{}/_cello/admin/v1/r2/put?bucket={BUCKET}&key=aborted.bin",
                node.internal
            ))
            .bearer_auth(TOKEN)
            .body(reqwest::Body::wrap_stream(futures::stream::iter(chunks)))
            .send()
            .await
    });
    // Either the 413 or a reset write: both are the refusal, and neither
    // leaves the node wedged behind a half-read body.
    if let Ok(response) = refused {
        assert_eq!(response.status().as_u16(), 413);
    }
    // Nothing persisted under the key...
    let (status, miss) = rt.block_on(admin_json(
        &node,
        "GET",
        &format!("/_cello/admin/v1/r2/head?bucket={BUCKET}&key=aborted.bin"),
        None,
    ));
    assert_eq!(status, 404, "{miss}");
    assert_eq!(miss["error"], "not_found", "{miss}");
    // ...and the node keeps serving new writes.
    let small = vec![b'a'; 1024];
    let put = rt.block_on(send(
        client()
            .put(format!(
                "http://{}/_cello/admin/v1/r2/put?bucket={BUCKET}&key=after.bin",
                node.internal
            ))
            .bearer_auth(TOKEN)
            .body(small.clone()),
    ));
    assert_eq!(put.status().as_u16(), 200);
    let (status, head) = rt.block_on(admin_json(
        &node,
        "GET",
        &format!("/_cello/admin/v1/r2/head?bucket={BUCKET}&key=after.bin"),
        None,
    ));
    assert_eq!(status, 200, "{head}");
    assert_eq!(head["size"], 1024, "{head}");
}

#[test]
fn admin_cells_list() {
    let node = TestNode::boot();
    let rt = runtime();

    // Touch a D1 database and a KV namespace so instances exist.
    let (status, _) = rt.block_on(admin_json(
        &node,
        "POST",
        "/_cello/admin/v1/d1/execute",
        Some(serde_json::json!({"database_id": DB, "sql": "CREATE TABLE c (x)"})),
    ));
    assert_eq!(status, 200);
    let (status, _) = rt.block_on(admin_json(
        &node,
        "POST",
        "/_cello/admin/v1/kv/put",
        Some(serde_json::json!({"namespace": NAMESPACE, "key": "k", "value_base64": "dg=="})),
    ));
    assert_eq!(status, 200);

    let (status, cells) = rt.block_on(admin_json(&node, "GET", "/_cello/admin/v1/cells", None));
    assert_eq!(status, 200, "{cells}");
    let scopes = cells["scopes"].as_array().cloned().unwrap_or_default();
    assert!(!scopes.is_empty(), "{cells}");
    assert!(
        scopes
            .iter()
            .all(|scope| scope.as_str().is_some_and(|scope| scope.contains(':'))),
        "{cells}"
    );

    // A class filter narrows to that class; an invalid one refuses.
    let (status, d1) = rt.block_on(admin_json(
        &node,
        "GET",
        "/_cello/admin/v1/cells?class=__D1Database",
        None,
    ));
    assert_eq!(status, 200, "{d1}");
    assert!(
        d1["scopes"]
            .as_array()
            .map(|scopes| !scopes.is_empty())
            .unwrap_or(false),
        "{d1}"
    );
    assert!(
        d1["scopes"]
            .as_array()
            .map(|scopes| scopes.iter().all(|scope| scope
                .as_str()
                .is_some_and(|scope| scope.starts_with("__D1Database:"))))
            .unwrap_or(false),
        "{d1}"
    );
    let (status, _) = rt.block_on(admin_json(
        &node,
        "GET",
        "/_cello/admin/v1/cells?class=no:colon",
        None,
    ));
    assert_eq!(status, 400);

    // A limit of one bounds the page.
    let (status, page) = rt.block_on(admin_json(
        &node,
        "GET",
        "/_cello/admin/v1/cells?limit=1",
        None,
    ));
    assert_eq!(status, 200, "{page}");
    assert_eq!(page["scopes"].as_array().map(Vec::len), Some(1), "{page}");
}
