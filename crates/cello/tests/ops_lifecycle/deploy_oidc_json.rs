// `cello deploy --json` reports the OIDC workload identity: the same issuer
// URL the node publishes in its discovery document and the same `sub` a
// Worker gets from `getToken()`, so a host platform can record the identity
// without re-deriving Cello's hashes.

// A black-box runner, not node code: it boots the real `cello` binary and
// polls TCP with wall-clock deadlines, so the execution boundary's injected
// clock/filesystem/async rules do not apply to it.
#![allow(clippy::disallowed_methods)]

use super::common::{self, cello_command};
use base64::Engine as _;
use serde_json::Value;
use sha2::{Digest, Sha256};

const SCRIPT: &str = "oidc-json-worker";
const ACCOUNT: &str = "test-oidc-json";
const ISSUER: &str = "https://fleet.example.com/cello-issuer";

fn write_project(dir: &std::path::Path) {
    std::fs::write(
        dir.join("wrangler.json"),
        serde_json::json!({
            "name": SCRIPT,
            "main": "worker.js",
            "compatibility_date": "2026-01-01",
            "no_bundle": true,
            "oidc_tokens": [
                { "binding": "API_TOKEN", "audience": "https://api.example.com" }
            ],
            "federated_credentials": [
                {
                    "binding": "CLAUDE",
                    "provider": "anthropic",
                    "organization_id": "00000000-0000-0000-0000-000000000000",
                    "federation_rule_id": "fdrl_01example"
                }
            ],
        })
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        dir.join("worker.js"),
        r#"export default {
  async fetch(request, env) {
    if (new URL(request.url).pathname === "/oidc-token") {
      return Response.json({ token: await env.API_TOKEN.getToken() });
    }
    return new Response("ok");
  },
};"#,
    )
    .unwrap();
}

/// The documented derivation: first 16 bytes of
/// `SHA-256("cello-oidc-worker-v1:" + account + NUL + script)`, hex.
fn expected_worker_id() -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"cello-oidc-worker-v1:");
    hasher.update(ACCOUNT.as_bytes());
    hasher.update(b"\0");
    hasher.update(SCRIPT.as_bytes());
    hex::encode(&hasher.finalize()[..16])
}

fn deploy_dry_run_json(project: &std::path::Path) -> Value {
    let output = cello_command(
        project,
        [
            ("NO_COLOR", "1"),
            ("CELLO_OIDC_ACCOUNT_ID", ACCOUNT),
            ("CELLO_OIDC_ISSUER", ISSUER),
        ],
    )
    .args(["deploy", project.to_str().unwrap(), "--dry-run", "--json"])
    .output()
    .expect("run cello deploy --dry-run --json");
    let text = format!(
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        output.status.success(),
        "deploy --dry-run --json failed: {text}"
    );
    serde_json::from_slice(&output.stdout).expect("one JSON deployment row")
}

fn token_claims(token: &str) -> Value {
    let parts: Vec<&str> = token.split('.').collect();
    assert_eq!(parts.len(), 3, "OIDC token has three JWT segments");
    serde_json::from_slice(
        &base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(parts[1])
            .expect("OIDC payload is base64url"),
    )
    .expect("OIDC payload is JSON")
}

#[test]
fn deploy_json_reports_oidc_identity() {
    let project = tempfile::tempdir().unwrap();
    write_project(project.path());
    let row = deploy_dry_run_json(project.path());
    assert_eq!(row["worker"], SCRIPT);
    let oidc = &row["oidc"];
    assert_eq!(oidc["issuer"], ISSUER, "oidc.issuer: {row}");
    assert_eq!(
        oidc["federated_issuer"],
        format!("{ISSUER}/federated"),
        "oidc.federated_issuer: {row}"
    );
    assert_eq!(
        oidc["subject"],
        format!("worker:{}", expected_worker_id()),
        "oidc.subject: {row}"
    );
}

#[test]
fn deploy_json_without_oidc_bindings_reports_null() {
    let project = tempfile::tempdir().unwrap();
    std::fs::write(
        project.path().join("wrangler.json"),
        r#"{"name": "oidc-json-worker", "main": "worker.js", "compatibility_date": "2026-01-01", "no_bundle": true}"#,
    )
    .unwrap();
    std::fs::write(
        project.path().join("worker.js"),
        "export default { fetch() { return new Response('ok'); } };",
    )
    .unwrap();
    let row = deploy_dry_run_json(project.path());
    assert_eq!(row["worker"], SCRIPT);
    assert_eq!(row["oidc"], Value::Null, "no OIDC bindings: {row}");
}

#[test]
fn deploy_json_matches_the_served_discovery_and_token() {
    let project = tempfile::tempdir().unwrap();
    write_project(project.path());
    let row = deploy_dry_run_json(project.path());

    let server = common::DevServer::start_with_env(
        project.path(),
        128,
        [
            ("CELLO_OIDC_ACCOUNT_ID", ACCOUNT),
            ("CELLO_OIDC_ISSUER", ISSUER),
        ],
    );
    let get = |path: &str| {
        let response = server
            .request(path, b"Connection: close\r\n")
            .unwrap_or_else(|| panic!("GET {path} got no answer"));
        let (head, body) = response
            .split_once("\r\n\r\n")
            .unwrap_or_else(|| panic!("GET {path} has no body: {response:?}"));
        assert!(
            head.starts_with("HTTP/1.1 200"),
            "GET {path} failed: {head}"
        );
        body.to_string()
    };
    let issuer_path = ISSUER
        .strip_prefix("https://fleet.example.com")
        .expect("issuer test origin");
    let discovery: Value = serde_json::from_str(&get(&format!(
        "{issuer_path}/.well-known/openid-configuration"
    )))
    .expect("discovery JSON");
    assert_eq!(
        discovery["issuer"].as_str(),
        Some(row["oidc"]["issuer"].as_str().expect("deploy oidc.issuer")),
        "the node serves the exact issuer deploy --json reports"
    );
    let token: Value = serde_json::from_str(&get("/oidc-token")).expect("token response JSON");
    let claims = token_claims(token["token"].as_str().expect("token string"));
    assert_eq!(
        claims["iss"].as_str(),
        row["oidc"]["issuer"].as_str(),
        "getToken() iss matches deploy --json"
    );
    assert_eq!(
        claims["sub"].as_str(),
        row["oidc"]["subject"].as_str(),
        "getToken() sub matches deploy --json"
    );
}
