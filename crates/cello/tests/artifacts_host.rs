// Copyright 2026 Ryuz Corp. Apache-2.0 license.

// Black-box coverage for the Artifacts operator host surface: the host
// control API on the internal listener, operator smart-HTTP access, bundle
// import, push webhooks (including across a node restart), uniform 401s,
// and the configurable push cap. It drives real `cello dev` nodes over raw
// sockets and the git CLI.
#![allow(clippy::disallowed_methods)]

mod common;

use std::collections::HashMap;
use std::io::{Read as _, Write as _};
use std::sync::{Arc, Mutex};

use common::DevServer;
use serde_json::{json, Value};

const OPERATOR_TOKEN: &str = "test-operator-token-9f2c4b7a1e5d8a3f6c0d9b4e7a1c5e8f2";
const WEBHOOK_SECRET: &str = "test-webhook-secret-4d8a2c6e0b3f5a7d9c1e4b6a8d0f2a5";

const WORKER: &str = r#"export default {
  async fetch() {
    return new Response("host-test");
  },
};
"#;

struct Delivery {
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

/// A minimal webhook endpoint: stores every POST body with its headers and
/// always answers 200.
fn start_receiver() -> (u16, Arc<Mutex<Vec<Delivery>>>) {
    let deliveries: Arc<Mutex<Vec<Delivery>>> = Arc::default();
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).expect("bind webhook receiver");
    let port = listener.local_addr().expect("receiver addr").port();
    let stored = Arc::clone(&deliveries);
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { break };
            stream
                .set_read_timeout(Some(std::time::Duration::from_secs(30)))
                .expect("receiver timeout");
            let mut head = Vec::new();
            let mut byte = [0u8; 1];
            while !head.ends_with(b"\r\n\r\n") {
                match stream.read(&mut byte) {
                    Ok(0) => break,
                    Ok(_) => head.push(byte[0]),
                    Err(_) => break,
                }
                if head.len() > 64 * 1024 {
                    break;
                }
            }
            let head_text = String::from_utf8_lossy(&head);
            let mut headers = HashMap::new();
            let mut content_length = 0usize;
            for line in head_text.split("\r\n").skip(1) {
                if let Some((name, value)) = line.split_once(':') {
                    if name.trim().eq_ignore_ascii_case("content-length") {
                        content_length = value.trim().parse().unwrap_or(0);
                    }
                    headers.insert(name.trim().to_lowercase(), value.trim().to_string());
                }
            }
            let mut body = vec![0u8; content_length.min(16 * 1024 * 1024)];
            let mut read = 0;
            while read < body.len() {
                match stream.read(&mut body[read..]) {
                    Ok(0) => break,
                    Ok(n) => read += n,
                    Err(_) => break,
                }
            }
            body.truncate(read);
            stored
                .lock()
                .expect("deliveries lock")
                .push(Delivery { headers, body });
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n");
        }
    });
    (port, deliveries)
}

/// Raw HTTP against either listener. Small responses; the server closes the
/// connection (`connection: close`).
fn http(
    port: u16,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &[u8],
) -> (u16, HashMap<String, String>, Vec<u8>) {
    let mut stream = std::net::TcpStream::connect(("127.0.0.1", port)).expect("connect to node");
    stream
        .set_read_timeout(Some(std::time::Duration::from_secs(60)))
        .expect("read timeout");
    let mut head = format!("{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\n").into_bytes();
    for (name, value) in headers {
        head.extend_from_slice(format!("{name}: {value}\r\n").as_bytes());
    }
    head.extend_from_slice(format!("content-length: {}\r\n", body.len()).as_bytes());
    head.extend_from_slice(b"connection: close\r\n\r\n");
    stream.write_all(&head).expect("write head");
    stream.write_all(body).expect("write body");
    let mut response = Vec::new();
    stream.read_to_end(&mut response).expect("read response");
    let split = response
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .expect("response has a head");
    let head_text = String::from_utf8_lossy(&response[..split]).to_string();
    let status: u16 = head_text
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .expect("response has a status");
    let mut response_headers = HashMap::new();
    for line in head_text.split("\r\n").skip(1) {
        if let Some((name, value)) = line.split_once(':') {
            response_headers.insert(name.trim().to_lowercase(), value.trim().to_string());
        }
    }
    (status, response_headers, response[split + 4..].to_vec())
}

fn host_request(
    server: &DevServer,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: &Value,
) -> (u16, Value) {
    host_request_port(server.internal_port(), method, path, token, body)
}

fn host_request_port(
    internal_port: u16,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: &Value,
) -> (u16, Value) {
    let raw = serde_json::to_vec(body).expect("encode host body");
    let mut headers = vec![("content-type", "application/json")];
    let bearer;
    if let Some(token) = token {
        bearer = format!("Bearer {token}");
        headers.push(("authorization", bearer.as_str()));
    }
    let (status, _, response_body) = http(internal_port, method, path, &headers, &raw);
    let value: Value = serde_json::from_slice(&response_body).expect("host answers JSON");
    (status, value)
}

fn host_get(server: &DevServer, path: &str, token: Option<&str>) -> (u16, Value) {
    host_get_port(server.internal_port(), path, token)
}

fn host_get_port(internal_port: u16, path: &str, token: Option<&str>) -> (u16, Value) {
    let mut headers = Vec::new();
    let bearer;
    if let Some(token) = token {
        bearer = format!("Bearer {token}");
        headers.push(("authorization", bearer.as_str()));
    }
    let (status, _, response_body) = http(internal_port, "GET", path, &headers, &[]);
    let value: Value = serde_json::from_slice(&response_body).expect("host answers JSON");
    (status, value)
}

fn write_project(project: &std::path::Path) {
    std::fs::write(project.join("worker.js"), WORKER).expect("write worker");
    let config = json!({
        "name": "artifacts-host-test",
        "main": "worker.js",
        "compatibility_date": "2026-11-01",
        "no_bundle": true,
    });
    std::fs::write(
        project.join("wrangler.json"),
        serde_json::to_string_pretty(&config).expect("render config"),
    )
    .expect("write config");
}

fn git(work: &std::path::Path, home: &std::path::Path, args: &[&str]) -> std::process::Output {
    git_with_env(work, home, args, &[])
}

/// `git` with extra environment entries (for `GIT_CONFIG_COUNT`-style
/// multi-valued config such as several `http.extraHeader` lines).
fn git_with_env(
    work: &std::path::Path,
    home: &std::path::Path,
    args: &[&str],
    extra_env: &[(&str, &str)],
) -> std::process::Output {
    let mut extra = vec![
        ("GIT_CONFIG_NOSYSTEM".to_string(), "1".to_string()),
        ("HOME".to_string(), home.to_string_lossy().into_owned()),
    ];
    extra.extend(
        extra_env
            .iter()
            .map(|(key, value)| ((*key).to_string(), (*value).to_string())),
    );
    let mut command = std::process::Command::new("git");
    command.current_dir(work).args(args);
    common::apply_hermetic_env(&mut command, home, extra);
    command.output().expect("run git")
}

fn git_ok(work: &std::path::Path, home: &std::path::Path, args: &[&str]) -> String {
    let output = git(work, home, args);
    assert!(
        output.status.success(),
        "git {args:?} failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn commit_file(work: &std::path::Path, home: &std::path::Path, name: &str, content: &[u8]) {
    std::fs::write(work.join(name), content).expect("write file");
    git_ok(work, home, &["add", name]);
    git_ok(
        work,
        home,
        &[
            "-c",
            "user.name=Host Test",
            "-c",
            "user.email=host@example.com",
            "commit",
            "-m",
            &format!("add {name}"),
        ],
    );
}

fn expected_signature(body: &[u8]) -> String {
    use hmac::{Hmac, KeyInit as _, Mac as _};
    use sha2::Sha256;
    let mut mac =
        Hmac::<Sha256>::new_from_slice(WEBHOOK_SECRET.as_bytes()).expect("HMAC accepts any key");
    mac.update(body);
    format!("sha256={}", hex::encode(mac.finalize().into_bytes()))
}

fn delivery_bodies(
    deliveries: &Arc<Mutex<Vec<Delivery>>>,
) -> Vec<(HashMap<String, String>, Value)> {
    deliveries
        .lock()
        .expect("deliveries lock")
        .iter()
        .filter_map(|delivery| {
            serde_json::from_slice::<Value>(&delivery.body)
                .ok()
                .map(|body| (delivery.headers.clone(), body))
        })
        .collect()
}

/// Poll until `ready` sees what it wants or the deadline passes.
fn poll_until(deadline: std::time::Duration, mut ready: impl FnMut() -> bool) {
    let start = std::time::Instant::now();
    while !ready() {
        assert!(
            start.elapsed() < deadline,
            "timed out waiting for webhook deliveries"
        );
        std::thread::sleep(std::time::Duration::from_millis(200));
    }
}

#[test]
fn artifacts_host_control_git_and_webhooks() {
    let (receiver_port, deliveries) = start_receiver();
    let project = tempfile::TempDir::new().expect("fixture project");
    write_project(project.path());
    let webhook_url = format!("http://127.0.0.1:{receiver_port}/hook");
    let env = [
        ("CELLO_OPERATOR_TOKEN", OPERATOR_TOKEN.to_string()),
        ("CELLO_ARTIFACTS_WEBHOOK_URL", webhook_url),
        ("CELLO_ARTIFACTS_WEBHOOK_SECRET", WEBHOOK_SECRET.to_string()),
    ];
    let server = DevServer::start_with_env(project.path(), 256, env);
    let op = Some(OPERATOR_TOKEN);

    // 1. Create through the host API: the binding's camelCase shape.
    let (status, created) = host_request(
        &server,
        "POST",
        "/_cello/artifacts/v1/namespaces/default/repos",
        op,
        &json!({"name": "host-demo", "description": "host test", "defaultBranch": "main"}),
    );
    assert_eq!(status, 201, "create: {created}");
    assert_eq!(created["name"], "host-demo");
    let repo_id = created["id"].as_str().expect("create returns id");
    assert!(repo_id.starts_with("repo_"), "id: {repo_id}");
    assert!(
        created["remote"]
            .as_str()
            .is_some_and(|remote| remote.contains("/git/default/host-demo.git")),
        "remote: {}",
        created["remote"]
    );
    assert!(
        created["token"]
            .as_str()
            .is_some_and(|token| token.starts_with("art_v2_x_")),
        "initial token looks minted"
    );

    // Info and list mirror the binding.
    let (status, info) = host_get(
        &server,
        "/_cello/artifacts/v1/namespaces/default/repos/host-demo",
        op,
    );
    assert_eq!(status, 200, "info: {info}");
    assert_eq!(info["name"], "host-demo");
    assert_eq!(info["id"], repo_id);
    let (status, listed) = host_get(
        &server,
        "/_cello/artifacts/v1/namespaces/default/repos?limit=50",
        op,
    );
    assert_eq!(status, 200, "list: {listed}");
    assert!(
        listed["repos"]
            .as_array()
            .is_some_and(|repos| repos.iter().any(|repo| repo["name"] == "host-demo")),
        "list contains host-demo: {listed}"
    );

    // Duplicate create is a 409 with the binding's code.
    let (status, duplicate) = host_request(
        &server,
        "POST",
        "/_cello/artifacts/v1/namespaces/default/repos",
        op,
        &json!({"name": "host-demo"}),
    );
    assert_eq!(status, 409, "duplicate: {duplicate}");
    assert_eq!(duplicate["error"]["code"], "ALREADY_EXISTS");

    // 2. Bundle import: full history in, full history out.
    let bundle_src = tempfile::TempDir::new().expect("bundle source");
    let bundle_home = tempfile::TempDir::new().expect("bundle home");
    git_ok(
        bundle_src.path(),
        bundle_home.path(),
        &["init", "-b", "main"],
    );
    commit_file(
        bundle_src.path(),
        bundle_home.path(),
        "first.txt",
        b"first\n",
    );
    commit_file(
        bundle_src.path(),
        bundle_home.path(),
        "second.txt",
        b"second\n",
    );
    git_ok(
        bundle_src.path(),
        bundle_home.path(),
        &["bundle", "create", "history.bundle", "--all"],
    );
    let bundle = std::fs::read(bundle_src.path().join("history.bundle")).expect("read bundle");
    let (status, imported, _) = {
        let bearer = format!("Bearer {OPERATOR_TOKEN}");
        let (status, _, body) = http(
            server.internal_port(),
            "POST",
            "/_cello/artifacts/v1/namespaces/default/repos/imported/import-bundle",
            &[
                ("content-type", "application/octet-stream"),
                ("authorization", bearer.as_str()),
            ],
            &bundle,
        );
        (
            status,
            serde_json::from_slice::<Value>(&body).expect("import answers JSON"),
            body,
        )
    };
    assert_eq!(status, 201, "import-bundle: {imported}");
    assert_eq!(imported["name"], "imported");

    // An existing non-empty repo refuses the bundle with a 409.
    let (status, conflict, _) = {
        let bearer = format!("Bearer {OPERATOR_TOKEN}");
        let (status, _, body) = http(
            server.internal_port(),
            "POST",
            "/_cello/artifacts/v1/namespaces/default/repos/imported/import-bundle",
            &[
                ("content-type", "application/octet-stream"),
                ("authorization", bearer.as_str()),
            ],
            &bundle,
        );
        (
            status,
            serde_json::from_slice::<Value>(&body).expect("import answers JSON"),
            body,
        )
    };
    assert_eq!(status, 409, "import-bundle conflict: {conflict}");
    assert_eq!(conflict["error"]["code"], "ALREADY_EXISTS");

    // An existing empty repo takes the bundle as its initial content.
    let (status, _) = host_request(
        &server,
        "POST",
        "/_cello/artifacts/v1/namespaces/default/repos",
        op,
        &json!({"name": "seeded"}),
    );
    assert_eq!(status, 201);
    let bearer = format!("Bearer {OPERATOR_TOKEN}");
    let (status, seeded_body) = {
        let (status, _, body) = http(
            server.internal_port(),
            "POST",
            "/_cello/artifacts/v1/namespaces/default/repos/seeded/import-bundle",
            &[
                ("content-type", "application/octet-stream"),
                ("authorization", bearer.as_str()),
            ],
            &bundle,
        );
        (
            status,
            serde_json::from_slice::<Value>(&body).expect("import answers JSON"),
        )
    };
    assert_eq!(status, 200, "seed empty: {seeded_body}");

    // The imported history clones over smart-HTTP with the operator token.
    let git_work = tempfile::TempDir::new().expect("git workdir");
    let git_home = tempfile::TempDir::new().expect("git home");
    let bearer_auth = format!("http.extraHeader=Authorization: Bearer {OPERATOR_TOKEN}");
    git_ok(
        git_work.path(),
        git_home.path(),
        &[
            "-c",
            &bearer_auth,
            "clone",
            &format!(
                "http://127.0.0.1:{}/git/default/imported.git",
                server.port()
            ),
            "imported",
        ],
    );
    let work = git_work.path().join("imported");
    assert_eq!(
        std::fs::read(work.join("second.txt")).expect("read file"),
        b"second\n"
    );
    let log = git_ok(work.as_path(), git_home.path(), &["log", "--oneline"]);
    assert_eq!(log.lines().count(), 2, "full history arrived: {log}");

    // 3. Minted tokens drive git; operator Basic works too.
    let (status, token) = host_request(
        &server,
        "POST",
        "/_cello/artifacts/v1/namespaces/default/repos/host-demo/tokens",
        op,
        &json!({"scope": "write"}),
    );
    assert_eq!(status, 201, "mint: {token}");
    let write_token = token["plaintext"].as_str().expect("mint returns token");
    let (status, tokens) = host_get(
        &server,
        "/_cello/artifacts/v1/namespaces/default/repos/host-demo/tokens",
        op,
    );
    assert_eq!(status, 200, "list tokens: {tokens}");
    let token_id = token["id"].as_str().expect("mint returns id");
    assert!(
        tokens["tokens"]
            .as_array()
            .is_some_and(|list| list.iter().any(|entry| entry["id"] == token_id)),
        "minted token is listed"
    );

    // Push to host-demo with the operator Bearer token.
    git_ok(
        git_work.path(),
        git_home.path(),
        &[
            "-c",
            &bearer_auth,
            "clone",
            &format!(
                "http://127.0.0.1:{}/git/default/host-demo.git",
                server.port()
            ),
            "host-demo",
        ],
    );
    let demo = git_work.path().join("host-demo");
    commit_file(
        demo.as_path(),
        git_home.path(),
        "op.txt",
        b"operator push\n",
    );
    git_ok(
        demo.as_path(),
        git_home.path(),
        &["-c", &bearer_auth, "push", "origin", "HEAD:refs/heads/main"],
    );

    // Push with the minted write token.
    let minted_auth = format!("http.extraHeader=Authorization: Bearer {write_token}");
    commit_file(
        demo.as_path(),
        git_home.path(),
        "minted.txt",
        b"minted push\n",
    );
    git_ok(
        demo.as_path(),
        git_home.path(),
        &["-c", &minted_auth, "push", "origin", "HEAD:refs/heads/main"],
    );

    // Operator Basic (password is the token) clones.
    use base64::Engine as _;
    let basic = base64::engine::general_purpose::STANDARD.encode(format!("host:{OPERATOR_TOKEN}"));
    let basic_auth = format!("http.extraHeader=Authorization: Basic {basic}");
    git_ok(
        git_work.path(),
        git_home.path(),
        &[
            "-c",
            &basic_auth,
            "clone",
            &format!(
                "http://127.0.0.1:{}/git/default/host-demo.git",
                server.port()
            ),
            "host-demo-basic",
        ],
    );

    // Host reads mirror the binding shapes.
    let (status, refs) = host_get(
        &server,
        "/_cello/artifacts/v1/namespaces/default/repos/host-demo/refs?prefix=refs/heads/",
        op,
    );
    assert_eq!(status, 200, "refs: {refs}");
    assert_eq!(refs["head"]["target"], "refs/heads/main");
    assert!(
        refs["refs"]
            .as_array()
            .is_some_and(|list| list.iter().any(|entry| entry["shortName"] == "main")),
        "main is listed: {refs}"
    );
    let (status, log) = host_get(
        &server,
        "/_cello/artifacts/v1/namespaces/default/repos/host-demo/log?limit=10",
        op,
    );
    assert_eq!(status, 200, "log: {log}");
    assert_eq!(log.as_array().map(Vec::len), Some(2), "two pushes: {log}");
    let head_hash = refs["head"]["hash"].as_str().expect("head hash");
    let (status, commit) = host_get(
        &server,
        &format!("/_cello/artifacts/v1/namespaces/default/repos/host-demo/commits/{head_hash}"),
        op,
    );
    assert_eq!(status, 200, "commit: {commit}");
    assert_eq!(commit["hash"], head_hash);
    let (status, tree) = host_get(
        &server,
        "/_cello/artifacts/v1/namespaces/default/repos/host-demo/tree?ref=main",
        op,
    );
    assert_eq!(status, 200, "tree: {tree}");
    assert!(
        tree["entries"]
            .as_array()
            .is_some_and(|entries| entries.iter().any(|entry| entry["name"] == "minted.txt")),
        "minted.txt is in the tree: {tree}"
    );
    let (status, file) = host_get(
        &server,
        "/_cello/artifacts/v1/namespaces/default/repos/host-demo/file?ref=main&path=minted.txt",
        op,
    );
    assert_eq!(status, 200, "file: {file}");

    // 4. Uniform 401s: wrong, missing, and unknown-repo credentials are
    // indistinguishable on both listeners.
    let (status, _) = host_get(
        &server,
        "/_cello/artifacts/v1/namespaces/default/repos/host-demo",
        None,
    );
    assert_eq!(status, 401, "host without token");
    let (status, denied) = host_get(
        &server,
        "/_cello/artifacts/v1/namespaces/default/repos/host-demo",
        Some("wrong-token"),
    );
    assert_eq!(status, 401, "host with wrong token: {denied}");
    for path in [
        "/git/default/host-demo.git/info/refs?service=git-upload-pack",
        "/git/default/no-such-repo.git/info/refs?service=git-upload-pack",
    ] {
        let (status, _, _) = http(server.port(), "GET", path, &[], &[]);
        assert_eq!(status, 401, "public git without token: {path}");
        let (status, _, _) = http(
            server.port(),
            "GET",
            path,
            &[("authorization", "Bearer wrong-token")],
            &[],
        );
        assert_eq!(status, 401, "public git with wrong token: {path}");
    }

    // A read-scoped token cannot push.
    let (status, read_token) = host_request(
        &server,
        "POST",
        "/_cello/artifacts/v1/namespaces/default/repos/host-demo/tokens",
        op,
        &json!({"scope": "read"}),
    );
    assert_eq!(status, 201, "mint read: {read_token}");
    let read_secret = read_token["plaintext"].as_str().expect("read token");
    let read_auth = format!("http.extraHeader=Authorization: Bearer {read_secret}");
    commit_file(
        demo.as_path(),
        git_home.path(),
        "denied.txt",
        b"must not land\n",
    );
    let denied_push = git(
        demo.as_path(),
        git_home.path(),
        &["-c", &read_auth, "push", "origin", "HEAD:refs/heads/main"],
    );
    assert!(!denied_push.status.success(), "read token push must fail");

    // Revoking the write token stick: its push now fails too.
    let (status, revoked) = {
        let (status, _, body) = http(
            server.internal_port(),
            "DELETE",
            &format!("/_cello/artifacts/v1/namespaces/default/repos/host-demo/tokens/{token_id}"),
            &[("authorization", format!("Bearer {OPERATOR_TOKEN}").as_str())],
            &[],
        );
        (
            status,
            serde_json::from_slice::<Value>(&body).expect("revoke answers JSON"),
        )
    };
    assert_eq!(status, 200, "revoke: {revoked}");
    assert_eq!(revoked, json!(true));
    commit_file(
        demo.as_path(),
        git_home.path(),
        "revoked.txt",
        b"must not land\n",
    );
    let revoked_push = git(
        demo.as_path(),
        git_home.path(),
        &["-c", &minted_auth, "push", "origin", "HEAD:refs/heads/main"],
    );
    assert!(
        !revoked_push.status.success(),
        "revoked token push must fail"
    );

    // 5. Webhooks: every push arrived exactly as documented.
    poll_until(std::time::Duration::from_secs(30), || {
        delivery_bodies(&deliveries)
            .iter()
            .any(|(_, body)| body.get("events").is_some())
    });
    // Signatures cover the exact posted bytes: recompute over the raw
    // stored bodies.
    for delivery in deliveries.lock().expect("deliveries lock").iter() {
        let signature = delivery.headers.get("x-artifacts-signature");
        assert_eq!(
            signature.map(String::as_str),
            Some(expected_signature(&delivery.body).as_str()),
            "HMAC covers the exact bytes"
        );
        let delivery_id = delivery.headers.get("x-artifacts-delivery");
        use sha2::{Digest as _, Sha256};
        assert_eq!(
            delivery_id.map(String::as_str),
            Some(hex::encode(Sha256::digest(&delivery.body)).as_str()),
            "delivery id is the body sha256"
        );
    }
    let ref_events: Vec<Value> = delivery_bodies(&deliveries)
        .into_iter()
        .filter_map(|(_, body)| body.get("events").cloned())
        .flat_map(|events| events.as_array().cloned().unwrap_or_default())
        .collect();
    let demo_events: Vec<&Value> = ref_events
        .iter()
        .filter(|event| event["repo"] == "host-demo" && event["namespace"] == "default")
        .collect();
    assert!(
        demo_events.len() >= 2,
        "both pushes delivered: {ref_events:?}"
    );
    for event in &demo_events {
        assert_eq!(event["repoId"], repo_id);
        assert_eq!(event["ref"], "refs/heads/main");
        assert_eq!(event["refType"], "branch");
        assert!(event["event"] == "ref.updated" || event["event"] == "ref.created");
        assert!(event["dedupKey"]
            .as_str()
            .is_some_and(|key| key.len() == 64));
        assert!(event["newSha"].as_str().is_some());
    }
    let mut keys: Vec<&str> = demo_events
        .iter()
        .filter_map(|event| event["dedupKey"].as_str())
        .collect();
    keys.sort_unstable();
    keys.dedup();
    assert_eq!(keys.len(), demo_events.len(), "no duplicate deliveries");
    // Repository lifecycle announcements are best-effort but the receiver
    // was up the whole time, so they must have landed.
    poll_until(std::time::Duration::from_secs(30), || {
        deliveries
            .lock()
            .expect("deliveries lock")
            .iter()
            .filter_map(|delivery| serde_json::from_slice::<Value>(&delivery.body).ok())
            .any(|body| body.get("event") == Some(&json!("repository.created")))
    });

    // 6. Restart: the cursor survived, so the next push delivers once and
    // the old pushes never replay.
    let before: Vec<Vec<u8>> = deliveries
        .lock()
        .expect("deliveries lock")
        .iter()
        .map(|delivery| delivery.body.clone())
        .collect();
    drop(server);
    let server = DevServer::start_with_env(
        project.path(),
        256,
        [
            ("CELLO_OPERATOR_TOKEN", OPERATOR_TOKEN.to_string()),
            (
                "CELLO_ARTIFACTS_WEBHOOK_URL",
                format!("http://127.0.0.1:{receiver_port}/hook"),
            ),
            ("CELLO_ARTIFACTS_WEBHOOK_SECRET", WEBHOOK_SECRET.to_string()),
        ],
    );
    let (status, info) = host_get(
        &server,
        "/_cello/artifacts/v1/namespaces/default/repos/host-demo",
        op,
    );
    assert_eq!(status, 200, "repo survived the restart: {info}");
    assert_eq!(info["id"], repo_id);

    // Push again: new batches arrive, old ones never replay.
    let demo = git_work.path().join("host-demo");
    commit_file(
        demo.as_path(),
        git_home.path(),
        "after-restart.txt",
        b"post restart\n",
    );
    git_ok(
        demo.as_path(),
        git_home.path(),
        &[
            "-c",
            &bearer_auth,
            "push",
            &format!(
                "http://127.0.0.1:{}/git/default/host-demo.git",
                server.port()
            ),
            "HEAD:refs/heads/main",
        ],
    );
    poll_until(std::time::Duration::from_secs(30), || {
        deliveries.lock().expect("deliveries lock").len() > before.len()
    });
    let after: Vec<Vec<u8>> = deliveries
        .lock()
        .expect("deliveries lock")
        .iter()
        .map(|delivery| delivery.body.clone())
        .collect();
    assert!(
        after.len() > before.len(),
        "the post-restart push delivered"
    );
    for body in &before {
        let count = after.iter().filter(|candidate| candidate == &body).count();
        assert_eq!(count, 1, "a pre-restart batch replayed after the restart");
    }

    // Delete through the host API; the name resolves no more.
    let (status, _, body) = http(
        server.internal_port(),
        "DELETE",
        "/_cello/artifacts/v1/namespaces/default/repos/host-demo",
        &[("authorization", format!("Bearer {OPERATOR_TOKEN}").as_str())],
        &[],
    );
    let deleted: Value = serde_json::from_slice(&body).expect("delete answers JSON");
    assert_eq!(status, 200, "delete: {deleted}");
    assert_eq!(deleted, json!(true));
    let (status, _) = host_get(
        &server,
        "/_cello/artifacts/v1/namespaces/default/repos/host-demo",
        op,
    );
    assert_eq!(status, 404, "deleted repo is gone");

    // The delete announced itself best-effort; the receiver was up.
    poll_until(std::time::Duration::from_secs(30), || {
        deliveries
            .lock()
            .expect("deliveries lock")
            .iter()
            .filter_map(|delivery| serde_json::from_slice::<Value>(&delivery.body).ok())
            .any(|body| body.get("event") == Some(&json!("repository.deleted")))
    });
}

#[test]
fn artifacts_host_push_cap_is_enforced() {
    let project = tempfile::TempDir::new().expect("fixture project");
    write_project(project.path());
    let server = DevServer::start_with_env(
        project.path(),
        256,
        [
            ("CELLO_OPERATOR_TOKEN", OPERATOR_TOKEN.to_string()),
            ("CELLO_ARTIFACTS_MAX_PUSH_BYTES", 1_048_576.to_string()),
        ],
    );
    let op = Some(OPERATOR_TOKEN);

    let (status, created) = host_request(
        &server,
        "POST",
        "/_cello/artifacts/v1/namespaces/default/repos",
        op,
        &json!({"name": "big-push"}),
    );
    assert_eq!(status, 201, "create: {created}");

    let git_work = tempfile::TempDir::new().expect("git workdir");
    let git_home = tempfile::TempDir::new().expect("git home");
    let bearer_auth = format!("http.extraHeader=Authorization: Bearer {OPERATOR_TOKEN}");
    git_ok(
        git_work.path(),
        git_home.path(),
        &[
            "-c",
            &bearer_auth,
            "clone",
            &format!(
                "http://127.0.0.1:{}/git/default/big-push.git",
                server.port()
            ),
            "big-push",
        ],
    );
    let work = git_work.path().join("big-push");

    // A 2 MiB incompressible file must trip the 1 MiB push cap. Deterministic
    // xorshift output: git's zlib pass cannot shrink it, so the pack the
    // client sends stays over the cap.
    let mut state = 0x243f_6a88_85a3_08d3u64;
    let big: Vec<u8> = (0..2 * 1024 * 1024)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 11) as u8
        })
        .collect();
    assert!(big.len() > 1_048_576);
    commit_file(work.as_path(), git_home.path(), "big.bin", &big);
    let refused = git(
        work.as_path(),
        git_home.path(),
        &["-c", &bearer_auth, "push", "origin", "HEAD:refs/heads/main"],
    );
    assert!(
        !refused.status.success(),
        "a pack over the cap must be refused"
    );

    // A small push on the same repo still lands: the refusal was the cap,
    // not a wedged repository. Re-clone so the refused commit never leaves
    // this machine.
    git_ok(
        git_work.path(),
        git_home.path(),
        &[
            "-c",
            &bearer_auth,
            "clone",
            &format!(
                "http://127.0.0.1:{}/git/default/big-push.git",
                server.port()
            ),
            "big-push-small",
        ],
    );
    let small_work = git_work.path().join("big-push-small");
    commit_file(
        small_work.as_path(),
        git_home.path(),
        "small.txt",
        b"small\n",
    );
    git_ok(
        small_work.as_path(),
        git_home.path(),
        &["-c", &bearer_auth, "push", "origin", "HEAD:refs/heads/main"],
    );
    let (status, log) = host_get(
        &server,
        "/_cello/artifacts/v1/namespaces/default/repos/big-push/log?limit=10",
        op,
    );
    assert_eq!(status, 200, "log: {log}");
    assert_eq!(log.as_array().map(Vec::len), Some(1));
}

#[test]
fn artifacts_host_operator_push_policy_header() {
    let project = tempfile::TempDir::new().expect("fixture project");
    write_project(project.path());
    let server = DevServer::start_with_env(
        project.path(),
        256,
        [("CELLO_OPERATOR_TOKEN", OPERATOR_TOKEN.to_string())],
    );
    let op = Some(OPERATOR_TOKEN);

    let (status, created) = host_request(
        &server,
        "POST",
        "/_cello/artifacts/v1/namespaces/default/repos",
        op,
        &json!({"name": "policy"}),
    );
    assert_eq!(status, 201, "create: {created}");

    let git_work = tempfile::TempDir::new().expect("git workdir");
    let git_home = tempfile::TempDir::new().expect("git home");
    let auth = format!("Authorization: Bearer {OPERATOR_TOKEN}");
    // Two `http.extraHeader` lines via GIT_CONFIG_COUNT: auth + policy.
    let base_env: Vec<(&str, &str)> = vec![
        ("GIT_CONFIG_COUNT", "2"),
        ("GIT_CONFIG_KEY_0", "http.extraHeader"),
        ("GIT_CONFIG_VALUE_0", &auth),
        ("GIT_CONFIG_KEY_1", "http.extraHeader"),
        (
            "GIT_CONFIG_VALUE_1",
            "X-Artifacts-Push-Policy: fast-forward",
        ),
    ];
    git_ok(
        git_work.path(),
        git_home.path(),
        &[
            "-c",
            &format!("http.extraHeader=Authorization: Bearer {OPERATOR_TOKEN}"),
            "clone",
            &format!("http://127.0.0.1:{}/git/default/policy.git", server.port()),
            "policy",
        ],
    );
    let work = git_work.path().join("policy");
    let push_with = |args: &[&str]| git_with_env(work.as_path(), git_home.path(), args, &base_env);

    // Create and fast-forward succeed under the header.
    commit_file(work.as_path(), git_home.path(), "a.txt", b"a\n");
    let first = git_ok(work.as_path(), git_home.path(), &["rev-parse", "HEAD"])
        .trim()
        .to_string();
    assert!(
        push_with(&["push", "origin", "HEAD:refs/heads/main"])
            .status
            .success(),
        "create under fast-forward must succeed"
    );
    commit_file(work.as_path(), git_home.path(), "b.txt", b"b\n");
    let second = git_ok(work.as_path(), git_home.path(), &["rev-parse", "HEAD"])
        .trim()
        .to_string();
    assert!(
        push_with(&["push", "origin", "HEAD:refs/heads/main"])
            .status
            .success(),
        "fast-forward under fast-forward must succeed"
    );

    // A divergent rewrite is refused, with the standard report-status `ng`.
    git_ok(
        work.as_path(),
        git_home.path(),
        &["reset", "--hard", &first],
    );
    commit_file(
        work.as_path(),
        git_home.path(),
        "diverged.txt",
        b"diverged\n",
    );
    let forced = push_with(&["push", "--force", "origin", "HEAD:refs/heads/main"]);
    assert!(
        !forced.status.success(),
        "force push under fast-forward must fail"
    );
    let stderr = String::from_utf8_lossy(&forced.stderr).into_owned();
    assert!(
        stderr.contains("rejected") || stderr.contains("non-fast-forward"),
        "git reports a normal rejection: {stderr}"
    );

    // So is a delete.
    let deleted = push_with(&["push", "origin", ":refs/heads/main"]);
    assert!(
        !deleted.status.success(),
        "delete under fast-forward must fail"
    );

    // Refused refs never land.
    let advertised = git_ok(
        work.as_path(),
        git_home.path(),
        &[
            "-c",
            &format!("http.extraHeader=Authorization: Bearer {OPERATOR_TOKEN}"),
            "ls-remote",
            &format!("http://127.0.0.1:{}/git/default/policy.git", server.port()),
            "refs/heads/main",
        ],
    );
    assert!(
        advertised.starts_with(&second),
        "tip untouched: {advertised}"
    );

    // Absent header: today's behavior, same refusals.
    let no_header = git(
        work.as_path(),
        git_home.path(),
        &[
            "-c",
            &format!("http.extraHeader=Authorization: Bearer {OPERATOR_TOKEN}"),
            "push",
            "--force",
            "origin",
            "HEAD:refs/heads/main",
        ],
    );
    assert!(
        !no_header.status.success(),
        "force push without the header must fail too"
    );

    // Garbage value: the push fails before any object moves (400).
    let bad_env: Vec<(&str, &str)> = vec![
        ("GIT_CONFIG_COUNT", "2"),
        ("GIT_CONFIG_KEY_0", "http.extraHeader"),
        ("GIT_CONFIG_VALUE_0", &auth),
        ("GIT_CONFIG_KEY_1", "http.extraHeader"),
        ("GIT_CONFIG_VALUE_1", "X-Artifacts-Push-Policy: everything"),
    ];
    let bad = git_with_env(
        work.as_path(),
        git_home.path(),
        &["push", "origin", "HEAD:refs/heads/main"],
        &bad_env,
    );
    assert!(!bad.status.success(), "unknown policy must fail");

    // The header is ignored for minted tokens: same garbage still pushes,
    // because the repo-scoped rules decide.
    let (status, token) = host_request(
        &server,
        "POST",
        "/_cello/artifacts/v1/namespaces/default/repos/policy/tokens",
        op,
        &json!({"scope": "write"}),
    );
    assert_eq!(status, 201, "mint: {token}");
    let minted = token["plaintext"].as_str().expect("minted token");
    let minted_auth = format!("Authorization: Bearer {minted}");
    let minted_env: Vec<(&str, &str)> = vec![
        ("GIT_CONFIG_COUNT", "2"),
        ("GIT_CONFIG_KEY_0", "http.extraHeader"),
        ("GIT_CONFIG_VALUE_0", &minted_auth),
        ("GIT_CONFIG_KEY_1", "http.extraHeader"),
        ("GIT_CONFIG_VALUE_1", "X-Artifacts-Push-Policy: everything"),
    ];
    git_ok(
        work.as_path(),
        git_home.path(),
        &["reset", "--hard", &second],
    );
    commit_file(work.as_path(), git_home.path(), "c.txt", b"c\n");
    let minted_push = git_with_env(
        work.as_path(),
        git_home.path(),
        &["push", "origin", "HEAD:refs/heads/main"],
        &minted_env,
    );
    assert!(
        minted_push.status.success(),
        "minted-token push ignores the header: {}",
        String::from_utf8_lossy(&minted_push.stderr)
    );

    // An operator push to a readOnly repo succeeds.
    let (status, _) = host_request(
        &server,
        "POST",
        "/_cello/artifacts/v1/namespaces/default/repos",
        op,
        &json!({"name": "frozen", "readOnly": true}),
    );
    assert_eq!(status, 201);
    git_ok(
        git_work.path(),
        git_home.path(),
        &[
            "-c",
            &format!("http.extraHeader=Authorization: Bearer {OPERATOR_TOKEN}"),
            "clone",
            &format!("http://127.0.0.1:{}/git/default/frozen.git", server.port()),
            "frozen",
        ],
    );
    let frozen = git_work.path().join("frozen");
    commit_file(frozen.as_path(), git_home.path(), "op.txt", b"operator\n");
    let frozen_push = git(
        frozen.as_path(),
        git_home.path(),
        &[
            "-c",
            &format!("http.extraHeader=Authorization: Bearer {OPERATOR_TOKEN}"),
            "push",
            "origin",
            "HEAD:refs/heads/main",
        ],
    );
    assert!(
        frozen_push.status.success(),
        "operator push to a readOnly repo must succeed: {}",
        String::from_utf8_lossy(&frozen_push.stderr)
    );

    // The `any` value grants admin semantics: force-push and delete land.
    let admin_env: Vec<(&str, &str)> = vec![
        ("GIT_CONFIG_COUNT", "2"),
        ("GIT_CONFIG_KEY_0", "http.extraHeader"),
        ("GIT_CONFIG_VALUE_0", &auth),
        ("GIT_CONFIG_KEY_1", "http.extraHeader"),
        ("GIT_CONFIG_VALUE_1", "X-Artifacts-Push-Policy: any"),
    ];
    let push_admin =
        |args: &[&str]| git_with_env(work.as_path(), git_home.path(), args, &admin_env);
    git_ok(
        work.as_path(),
        git_home.path(),
        &["reset", "--hard", &first],
    );
    commit_file(
        work.as_path(),
        git_home.path(),
        "admin-rewrite.txt",
        b"admin rewrite\n",
    );
    let admin_forced = push_admin(&["push", "--force", "origin", "HEAD:refs/heads/main"]);
    assert!(
        admin_forced.status.success(),
        "force push with the admin value must succeed: {}",
        String::from_utf8_lossy(&admin_forced.stderr)
    );
    let admin_tip = git_ok(
        work.as_path(),
        git_home.path(),
        &[
            "-c",
            &format!("http.extraHeader=Authorization: Bearer {OPERATOR_TOKEN}"),
            "ls-remote",
            &format!("http://127.0.0.1:{}/git/default/policy.git", server.port()),
            "refs/heads/main",
        ],
    );
    let rewritten = git_ok(work.as_path(), git_home.path(), &["rev-parse", "HEAD"])
        .trim()
        .to_string();
    assert!(
        admin_tip.starts_with(&rewritten),
        "forced tip landed: {admin_tip}"
    );
    git_ok(work.as_path(), git_home.path(), &["branch", "doomed"]);
    let branch_pushed = push_admin(&["push", "origin", "refs/heads/doomed"]);
    assert!(
        branch_pushed.status.success(),
        "branch create with the admin value must succeed: {}",
        String::from_utf8_lossy(&branch_pushed.stderr)
    );
    let branch_deleted = push_admin(&["push", "origin", ":refs/heads/doomed"]);
    assert!(
        branch_deleted.status.success(),
        "branch delete with the admin value must succeed: {}",
        String::from_utf8_lossy(&branch_deleted.stderr)
    );
    let after_delete = git_ok(
        work.as_path(),
        git_home.path(),
        &[
            "-c",
            &format!("http.extraHeader=Authorization: Bearer {OPERATOR_TOKEN}"),
            "ls-remote",
            &format!("http://127.0.0.1:{}/git/default/policy.git", server.port()),
            "refs/heads/doomed",
        ],
    );
    assert!(
        after_delete.trim().is_empty(),
        "deleted branch is gone: {after_delete}"
    );
}

/// A raw `cello` serve node (not the dev supervisor): boots `--bucket
/// cello-dev` on a fresh local store. Without `--no-deployment` the caller
/// asserts on the idle behavior itself, so this never waits.
fn spawn_serve(
    project: &std::path::Path,
    store: &std::path::Path,
    extra_env: Vec<(String, String)>,
    extra_args: &[&str],
) -> (std::process::Child, Arc<Mutex<Vec<String>>>) {
    // The internal dev store is a SQLite file, not a directory.
    let database = store.join("dev-store.db");
    let mut base = vec![
        ("NO_COLOR".to_string(), "1".to_string()),
        (
            "CELLO_INTERNAL_DEV_STORE".to_string(),
            database.to_string_lossy().into_owned(),
        ),
    ];
    base.extend(extra_env);
    let mut command = common::cello_command(project, base);
    command
        .arg("--bucket")
        .arg("cello-dev")
        .arg("--listen")
        .arg("127.0.0.1:0")
        .arg("--internal-listen")
        .arg("127.0.0.1:0");
    for argument in extra_args {
        command.arg(argument);
    }
    command.stdout(std::process::Stdio::piped());
    command.stderr(std::process::Stdio::piped());
    let mut child = command.spawn().expect("spawn cello serve");
    let lines: Arc<Mutex<Vec<String>>> = Arc::default();
    let collect = Arc::clone(&lines);
    let mut stdout = child.stdout.take().expect("piped stdout");
    std::thread::spawn(move || {
        use std::io::BufRead as _;
        let mut reader = std::io::BufReader::new(&mut stdout);
        let mut line = String::new();
        while reader.read_line(&mut line).is_ok_and(|read| read > 0) {
            collect
                .lock()
                .expect("announce lock")
                .push(std::mem::take(&mut line));
        }
    });
    // Drain stderr so a chatty child can never block on a full pipe.
    let mut stderr = child.stderr.take().expect("piped stderr");
    std::thread::spawn(move || {
        let mut sink = Vec::new();
        let _ = stderr.read_to_end(&mut sink);
    });
    (child, lines)
}

fn kill(child: &mut std::process::Child) {
    let _ = child.kill();
    let _ = child.wait();
}

fn announced_port(lines: &Mutex<Vec<String>>, prefix: &str) -> Option<u16> {
    common::announced(lines, prefix)?
        .rsplit_once(':')
        .and_then(|(_, port)| port.parse().ok())
}

#[test]
fn artifacts_host_no_deployment_serve() {
    // A dedicated storage node: fresh bucket, no Worker deployment, no
    // pointer — yet the internal host API and smart-HTTP answer.
    let project = tempfile::TempDir::new().expect("fixture project");
    let store = tempfile::TempDir::new().expect("local store");
    let (mut child, lines) = spawn_serve(
        project.path(),
        store.path(),
        vec![(
            "CELLO_OPERATOR_TOKEN".to_string(),
            OPERATOR_TOKEN.to_string(),
        )],
        &["--no-deployment"],
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);
    let (public, internal) = loop {
        assert!(
            child.try_wait().expect("poll child").is_none(),
            "serve node exited during boot: {:?}",
            lines.lock().expect("announce lock").join("\n")
        );
        let addresses = announced_port(&lines, "cello listening on ")
            .zip(announced_port(&lines, "cello internal listening on "));
        if let Some(addresses) = addresses {
            break addresses;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "serve node did not announce: {:?}",
            lines.lock().expect("announce lock").join("\n")
        );
        std::thread::sleep(std::time::Duration::from_millis(200));
    };

    let op = Some(OPERATOR_TOKEN);
    let (status, created) = host_request_port(
        internal,
        "POST",
        "/_cello/artifacts/v1/namespaces/default/repos",
        op,
        &json!({"name": "storage-node"}),
    );
    assert_eq!(
        status, 201,
        "host API answers with no deployment: {created}"
    );
    let (status, info) = host_get_port(
        internal,
        "/_cello/artifacts/v1/namespaces/default/repos/storage-node",
        op,
    );
    assert_eq!(status, 200, "info: {info}");

    // Smart-HTTP works too: clone the empty repo, push, read it back.
    let git_work = tempfile::TempDir::new().expect("git workdir");
    let git_home = tempfile::TempDir::new().expect("git home");
    git_ok(
        git_work.path(),
        git_home.path(),
        &[
            "-c",
            &format!("http.extraHeader=Authorization: Bearer {OPERATOR_TOKEN}"),
            "clone",
            &format!("http://127.0.0.1:{public}/git/default/storage-node.git"),
            "storage-node",
        ],
    );
    let work = git_work.path().join("storage-node");
    commit_file(work.as_path(), git_home.path(), "seed.txt", b"seed\n");
    let pushed = git(
        work.as_path(),
        git_home.path(),
        &[
            "-c",
            &format!("http.extraHeader=Authorization: Bearer {OPERATOR_TOKEN}"),
            "push",
            "origin",
            "HEAD:refs/heads/main",
        ],
    );
    assert!(
        pushed.status.success(),
        "operator push lands with no deployment: {}",
        String::from_utf8_lossy(&pushed.stderr)
    );
    kill(&mut child);
}

#[test]
fn artifacts_host_no_deployment_flag_validation() {
    // Contradictory and meaningless combos fail fast, before any boot.
    let project = tempfile::TempDir::new().expect("fixture project");
    for args in [
        vec!["--no-deployment"],
        vec!["--control-plane", "--no-deployment"],
    ] {
        let mut command = common::cello_command(project.path(), common::NO_EXTRA_ENV);
        command.args(&args);
        let output = command.output().expect("run cello");
        assert!(
            !output.status.success(),
            "--no-deployment misuse must fail: {args:?}"
        );
    }
}

#[test]
fn artifacts_host_waits_for_pointer_without_flag() {
    // The old behavior, pinned: without --no-deployment a fresh bucket
    // idles on the deployment pointer and serves nothing.
    let project = tempfile::TempDir::new().expect("fixture project");
    let store = tempfile::TempDir::new().expect("local store");
    let (mut child, lines) = spawn_serve(project.path(), store.path(), Vec::new(), &[]);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(12);
    while std::time::Instant::now() < deadline {
        assert!(
            child.try_wait().expect("poll child").is_none(),
            "node must idle, not exit"
        );
        assert!(
            announced_port(&lines, "cello listening on ").is_none(),
            "node must not serve before the pointer lands"
        );
        std::thread::sleep(std::time::Duration::from_millis(200));
    }
    kill(&mut child);
}
