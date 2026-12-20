// Copyright 2026 Deno Land Inc. Apache-2.0 license.
//
// Modified by Ryuz Corp (Cello): ai, send_email, version_metadata and
// limits.subrequests binding conformance.

// A black-box runner, not node code: it drives `cello dev` against a local
// fixture project and checks the HTTP responses.
#![allow(clippy::disallowed_methods)]

mod common;

use base64::Engine as _;
use common::DevServer;
use serde_json::{json, Value};

const WORKER: &str = r#"
import { EmailMessage } from "cloudflare:email";
import { DurableObject } from "cloudflare:workers";
import { connect } from "cloudflare:sockets";

export class Counter extends DurableObject {
  async fetch() {
    return new Response("do-ok");
  }
  async ping() {
    return "pong";
  }
}

const capture = async (fn) => {
  try {
    return { ok: true, value: await fn() };
  } catch (error) {
    return {
      ok: false,
      name: error?.name,
      message: error?.message,
      code: error?.code,
      status: error?.status,
      resource: error?.resource,
      reason: error?.reason,
      retryAt: error?.retryAt,
      apiError: error?.error,
    };
  }
};

export default {
  async fetch(request, env) {
    const path = new URL(request.url).pathname;
    if (path === "/send") {
      const body = await request.json();
      if (body.to[0] === "fail@example.com") {
        return Response.json(
          { error: "E_RECIPIENT_NOT_ALLOWED", message: "recipient declined" },
          { status: 403 },
        );
      }
      return Response.json({ messageId: "msg-1", body });
    }
    if (path === "/ai/run") {
      const body = await request.json();
      if (body.model === "limit") {
        return Response.json(
          {
            error: "rate_limited",
            message: "slow down",
            resource: "neurons",
            reason: "quota",
            retryAt: "2026-12-18T00:00:00Z",
          },
          { status: 429 },
        );
      }
      return Response.json({ received: body });
    }
    if (path === "/helper") return Response.json({ ok: true });
    if (path === "/oidc-token") {
      return Response.json({ token: await env.API_TOKEN.getToken() });
    }
    if (path === "/oidc-deny") {
      return Response.json(
        await capture(() => env.CLAUDE.fetch("https://example.com/")),
      );
    }
    if (path === "/app/.well-known/openid-configuration") {
      return Response.json({ worker: true });
    }
    if (path === "/artifacts") {
      const created = await env.ARTIFACTS.create("bindings-demo", {
        description: "binding test",
        setDefaultBranch: "main",
      });
      using repo = await env.ARTIFACTS.get("bindings-demo");
      const info = await repo.info();
      const token = await repo.createToken("read", 3600);
      const badScope = await capture(() => repo.createToken(123, 3600));
      const forgedBinding = await capture(
        () => new env.ARTIFACTS.constructor("other"),
      );
      const forgedRepo = await capture(
        () => new repo.constructor("other", "bindings-demo"),
      );
      const listed = await env.ARTIFACTS.list({ limit: 10 });
      const duplicate = await capture(() =>
        env.ARTIFACTS.create("bindings-demo"),
      );
      const missing = await capture(() =>
        env.ARTIFACTS.get("missing-repo"),
      );
      const refs = await repo.listRefs();
      const tree = await repo.readTree({ ref: "main" });
      const deleted = await env.ARTIFACTS.delete("bindings-demo");
      return Response.json({
        created: {
          name: created.name,
          defaultBranch: created.defaultBranch,
          remote: created.remote,
          hasToken: created.token.startsWith("art_v2_x_"),
        },
        info: {
          name: info.name,
          defaultBranch: info.defaultBranch,
          description: info.description,
          remote: info.remote,
        },
        token: {
          scope: token.scope,
          hasPlaintext: token.plaintext.startsWith("art_v2_x_"),
          hasExpiresAt: typeof token.expiresAt === "string",
        },
        badScope: { code: badScope.code },
        forgedBinding: { ok: forgedBinding.ok, name: forgedBinding.name },
        forgedRepo: { ok: forgedRepo.ok, name: forgedRepo.name },
        listed: {
          total: listed.total,
          hasReady: listed.repos.some(
            (repo) => repo.name === "bindings-demo" && repo.status === "ready",
          ),
        },
        duplicate: { code: duplicate.code },
        missing: { code: missing.code },
        refs: refs.head.target,
        refsCount: refs.refs.length,
        tree,
        deleted,
      });
    }
    if (path === "/artifacts-git-create") {
      const created = await env.ARTIFACTS.create("bindings-git-demo");
      return Response.json({
        name: created.name,
        token: created.token,
        remote: created.remote,
      });
    }
    if (path === "/artifacts-git-check") {
      using repo = await env.ARTIFACTS.get("bindings-git-demo");
      const log = await repo.log({ ref: "main" });
      const file = await repo.readFile({ ref: "main", path: "hello.txt" });
      const refs = await repo.listRefs();
      const fileText = file === null ? null : await file.text();
      const deleted = await env.ARTIFACTS.delete("bindings-git-demo");
      return Response.json({ log, fileText, refs, deleted });
    }
    if (path === "/email") {
      const message = new EmailMessage(
        "from@example.com",
        "to@example.com",
        "Subject: hi\r\n\r\nbody",
      );
      const out = {
        version: env.VERSION,
        message: {
          from: message.from,
          to: message.to,
          rawIsStream: message.raw instanceof ReadableStream,
        },
        missingArgs: await capture(() => new EmailMessage("a", "b")),
        badRaw: await capture(() => new EmailMessage("a", "b", {})),
        sent: await env.EMAIL.send(
          new EmailMessage(
            "from@example.com",
            "to@example.com",
            "Subject: hi\r\n\r\nbody",
          ),
        ),
        badSender: await capture(() =>
          env.EMAIL.send(
            new EmailMessage("other@example.com", "to@example.com", "x"),
          ),
        ),
        badDestination: await capture(() =>
          env.EMAIL.send(
            new EmailMessage("from@example.com", "other@example.com", "x"),
          ),
        ),
        serviceError: await capture(() =>
          env.EMAIL2.send(
            new EmailMessage("from@example.com", "fail@example.com", "x"),
          ),
        ),
      };
      return Response.json(out);
    }
    if (path === "/ai") {
      const out = {
        wire: await env.AI.run("echo", { prompt: "hi" }),
        limit: await capture(() => env.AI.run("limit", { prompt: "x" })),
      };
      return Response.json(out);
    }
    if (path === "/subrequests") {
      const out = [];
      for (let i = 0; i < 3; i++) {
        out.push(
          await capture(async () => {
            const response = await fetch(env.HELPER);
            return { status: response.status, body: await response.json() };
          }),
        );
      }
      return Response.json(out);
    }
    if (path === "/service-cap") {
      const out = [];
      for (let i = 0; i < 3; i++) {
        out.push(
          await capture(async () => {
            const response = await env.OUTBOUND.fetch(
              "https://bindings/helper",
            );
            return { status: response.status, body: await response.json() };
          }),
        );
      }
      return Response.json(out);
    }
    if (path === "/ai-cap") {
      const out = [];
      for (let i = 0; i < 3; i++) {
        out.push(
          await capture(async () => {
            const result = await env.AI.run("echo", { prompt: "x" });
            return { action: result.received.action };
          }),
        );
      }
      return Response.json(out);
    }
    if (path === "/do-fetch") {
      const stub = env.OBJECT.get(env.OBJECT.idFromName("counter"));
      const out = [];
      for (let i = 0; i < 3; i++) {
        out.push(
          await capture(async () => {
            const response = await stub.fetch("https://do.test/");
            return { status: response.status, body: await response.text() };
          }),
        );
      }
      return Response.json(out);
    }
    if (path === "/do-rpc") {
      const stub = env.OBJECT.get(env.OBJECT.idFromName("counter"));
      const out = [];
      for (let i = 0; i < 3; i++) {
        out.push(await capture(() => stub.ping()));
      }
      return Response.json(out);
    }
    if (path === "/connect") {
      const port = Number(new URL(env.HELPER).port);
      const out = [];
      for (let i = 0; i < 3; i++) {
        out.push(
          await capture(async () => {
            const socket = connect({ hostname: "127.0.0.1", port });
            try {
              await socket.opened;
              return { connected: true };
            } finally {
              await socket.close();
            }
          }),
        );
      }
      return Response.json(out);
    }
    return new Response("not found", { status: 404 });
  },
};
"#;

fn get_json(server: &DevServer, path: &str) -> Value {
    let response = server
        .request(path, b"Connection: close\r\n")
        .expect("cello answers");
    let (head, body) = response
        .split_once("\r\n\r\n")
        .expect("HTTP response has a body separator");
    assert!(
        head.starts_with("HTTP/1.1 200"),
        "GET {path} failed: {head}\n{body}"
    );
    serde_json::from_str(body)
        .unwrap_or_else(|error| panic!("GET {path} returned invalid JSON ({error}): {body}"))
}

#[test]
fn ai_email_metadata_and_subrequest_bindings() {
    // A local origin for the subrequest-cap probes: global fetch() charges the
    // invocation's subrequest budget, while a same-isolate service fast path
    // does not.
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).expect("bind helper");
    let port = listener.local_addr().expect("helper addr").port();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { break };
            let mut buffer = [0u8; 1024];
            use std::io::{Read as _, Write as _};
            let _ = stream.read(&mut buffer);
            let body = r#"{"ok":true}"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(response.as_bytes());
        }
    });
    let project = tempfile::TempDir::new().expect("fixture project");
    std::fs::write(project.path().join("worker.js"), WORKER).expect("write worker");
    let config = json!({
        "name": "bindings",
        "main": "worker.js",
        "compatibility_date": "2026-11-01",
        "no_bundle": true,
        "ai": { "binding": "AI", "service": "bindings" },
        "send_email": [
            {
                "name": "EMAIL",
                "destination_address": "to@example.com",
                "allowed_sender_addresses": ["from@example.com"],
                "service": "bindings"
            },
            {
                "name": "EMAIL2",
                "allowed_destination_addresses": ["to@example.com", "fail@example.com"],
                "allowed_sender_addresses": ["from@example.com"],
                "service": "bindings"
            }
        ],
        "version_metadata": {
            "binding": "VERSION",
            "id": "ver-1",
            "tag": "tag-1",
            "timestamp": "2026-12-17T00:00:00Z"
        },
        "artifacts": [
            { "binding": "ARTIFACTS", "namespace": "default" }
        ],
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
        "durable_objects": {
            "bindings": [{ "name": "OBJECT", "class_name": "Counter" }]
        },
        "migrations": [{ "tag": "v1", "new_sqlite_classes": ["Counter"] }],
        "services": [{ "binding": "OUTBOUND", "service": "bindings" }],
        "vars": { "HELPER": format!("http://127.0.0.1:{port}/") },
        "limits": { "subrequests": 2 }
    });
    std::fs::write(
        project.path().join("wrangler.json"),
        serde_json::to_string_pretty(&config).expect("render config"),
    )
    .expect("write config");

    let server = DevServer::start(project.path(), 128);

    let token_response = get_json(&server, "/oidc-token");
    let token = token_response["token"]
        .as_str()
        .expect("OIDC token is a string");
    let parts: Vec<&str> = token.split('.').collect();
    assert_eq!(parts.len(), 3, "OIDC token has three JWT segments");
    let claims: Value = serde_json::from_slice(
        &base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(parts[1])
            .expect("OIDC payload is base64url"),
    )
    .expect("OIDC payload is JSON");
    assert_eq!(claims["aud"], "https://api.example.com");
    assert_eq!(claims["execution"], "deployed");
    let issuer = claims["iss"].as_str().expect("issuer claim");
    let issuer_path = issuer
        .strip_prefix(&format!("http://127.0.0.1:{}", server.port()))
        .expect("issuer uses the node origin");
    assert!(issuer_path.starts_with('/'), "issuer path: {issuer_path}");
    assert_eq!(
        claims["worker_id"].as_str().map(str::len),
        Some(32),
        "worker_id claim is 32 hex characters"
    );

    let discovery_response = server
        .request(
            &format!("{issuer_path}/.well-known/openid-configuration"),
            b"Connection: close\r\n",
        )
        .expect("discovery response");
    let (discovery_head, discovery_body) = discovery_response
        .split_once("\r\n\r\n")
        .expect("discovery has a body");
    assert!(
        discovery_head.starts_with("HTTP/1.1 200"),
        "discovery failed: {discovery_head}"
    );
    let discovery: Value = serde_json::from_str(discovery_body).expect("discovery JSON");
    assert_eq!(discovery["issuer"], issuer);
    assert_eq!(
        discovery["jwks_uri"],
        format!("{issuer}/.well-known/jwks.json")
    );
    let jwks_response = server
        .request(
            &format!("{issuer_path}/.well-known/jwks.json"),
            b"Connection: close\r\n",
        )
        .expect("jwks response");
    let (jwks_head, jwks_body) = jwks_response.split_once("\r\n\r\n").expect("jwks body");
    assert!(
        jwks_head.starts_with("HTTP/1.1 200"),
        "jwks failed: {jwks_head}"
    );
    let jwks: Value = serde_json::from_str(jwks_body).expect("jwks JSON");
    let keys = jwks["keys"].as_array().expect("JWKS keys array");
    assert!(
        keys.iter().any(|key| key["alg"] == "ES256"),
        "JWKS should publish ES256 at startup"
    );
    assert!(
        keys.iter().any(|key| key["alg"] == "RS256"),
        "JWKS should publish RS256 before any RS256 token is issued"
    );
    assert_eq!(jwks["keys"][0]["kty"], "EC");
    assert_eq!(jwks["keys"][0]["alg"], "ES256");
    assert_eq!(jwks["keys"][0]["crv"], "P-256");
    let federated_response = server
        .request(
            &format!("{issuer_path}/federated/.well-known/openid-configuration"),
            b"Connection: close\r\n",
        )
        .expect("federated discovery response");
    let (federated_head, federated_body) = federated_response
        .split_once("\r\n\r\n")
        .expect("federated discovery body");
    assert!(
        federated_head.starts_with("HTTP/1.1 200"),
        "federated discovery failed: {federated_head}"
    );
    let federated: Value = serde_json::from_str(federated_body).expect("federated discovery JSON");
    assert_eq!(federated["issuer"], format!("{issuer}/federated"));

    let denied = get_json(&server, "/oidc-deny");
    assert_eq!(denied["ok"], false);
    assert!(
        denied["message"]
            .as_str()
            .is_some_and(|message| message.contains("anthropic_host_not_allowed")),
        "denied fetch: {denied}"
    );
    let worker_well_known = get_json(&server, "/app/.well-known/openid-configuration");
    assert_eq!(worker_well_known["worker"], true);

    let email = get_json(&server, "/email");
    assert_eq!(
        email["version"],
        json!({
            "id": "ver-1",
            "tag": "tag-1",
            "timestamp": "2026-12-17T00:00:00Z"
        })
    );
    assert_eq!(
        email["message"],
        json!({
            "from": "from@example.com",
            "to": "to@example.com",
            "rawIsStream": true
        })
    );
    assert_eq!(email["missingArgs"]["name"], "TypeError");
    assert_eq!(email["badRaw"]["name"], "TypeError");
    let raw = base64::engine::general_purpose::STANDARD.encode("Subject: hi\r\n\r\nbody");
    assert_eq!(
        email["sent"],
        json!({
            "messageId": "msg-1",
            "body": {
                "from": "from@example.com",
                "to": ["to@example.com"],
                "raw": raw
            }
        })
    );
    assert_eq!(
        email["badSender"]["message"],
        "email from other@example.com not allowed"
    );
    assert_eq!(
        email["badDestination"]["message"],
        "email to other@example.com not allowed"
    );
    assert_eq!(email["serviceError"]["message"], "recipient declined");
    assert_eq!(email["serviceError"]["code"], "E_RECIPIENT_NOT_ALLOWED");
    assert_eq!(email["serviceError"]["status"], 403);

    let artifacts = get_json(&server, "/artifacts");
    assert_eq!(artifacts["created"]["name"], "bindings-demo");
    assert_eq!(artifacts["created"]["defaultBranch"], "main");
    assert_eq!(artifacts["created"]["hasToken"], true);
    assert!(artifacts["created"]["remote"]
        .as_str()
        .is_some_and(|remote| remote.ends_with("/git/default/bindings-demo.git")));
    assert_eq!(artifacts["info"]["name"], "bindings-demo");
    assert_eq!(artifacts["info"]["description"], "binding test");
    assert_eq!(artifacts["info"]["remote"], artifacts["created"]["remote"]);
    assert_eq!(artifacts["token"]["scope"], "read");
    assert_eq!(artifacts["token"]["hasPlaintext"], true);
    assert_eq!(artifacts["token"]["hasExpiresAt"], true);
    assert_eq!(artifacts["badScope"]["code"], "INVALID_INPUT");
    assert_eq!(artifacts["forgedBinding"]["ok"], false);
    assert_eq!(artifacts["forgedBinding"]["name"], "TypeError");
    assert_eq!(artifacts["forgedRepo"]["ok"], false);
    assert_eq!(artifacts["forgedRepo"]["name"], "TypeError");
    assert_eq!(artifacts["listed"]["total"], 1);
    assert_eq!(artifacts["listed"]["hasReady"], true);
    assert_eq!(artifacts["duplicate"]["code"], "ALREADY_EXISTS");
    assert_eq!(artifacts["missing"]["code"], "NOT_FOUND");
    assert_eq!(artifacts["refs"], "refs/heads/main");
    assert_eq!(artifacts["refsCount"], 0);
    assert!(artifacts["tree"].is_null());
    assert_eq!(artifacts["deleted"], true);

    // The Artifacts binding's remote URL must serve Git smart HTTP from the
    // node's public ingress, not just from the in-process router.
    let created = get_json(&server, "/artifacts-git-create");
    let token = created["token"].as_str().expect("git token").to_string();
    let remote = created["remote"].as_str().expect("git remote").to_string();
    assert!(
        remote.contains("/git/default/bindings-git-demo.git"),
        "{remote}"
    );
    let remote_path = remote
        .split_once("://")
        .and_then(|(_, rest)| rest.split_once('/'))
        .map(|(_, path)| path)
        .expect("remote has a path");
    let local_remote = format!("http://127.0.0.1:{}/{remote_path}", server.port());
    let git_work = tempfile::TempDir::new().expect("git workdir");
    let git_home = tempfile::TempDir::new().expect("git home");
    let git = |args: &[&str]| {
        let mut command = std::process::Command::new("git");
        command.current_dir(git_work.path()).args(args);
        common::apply_hermetic_env(
            &mut command,
            git_home.path(),
            [("GIT_CONFIG_NOSYSTEM", "1")],
        );
        let output = command.output().expect("run git");
        assert!(
            output.status.success(),
            "git {args:?} failed:\nstdout: {}\nstderr: {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    };
    git(&["init", "-b", "main"]);
    std::fs::write(git_work.path().join("hello.txt"), "from git\n").unwrap();
    git(&["add", "hello.txt"]);
    git(&[
        "-c",
        "user.name=Binding Test",
        "-c",
        "user.email=test@example.com",
        "commit",
        "-m",
        "binding git commit",
    ]);
    git(&["remote", "add", "origin", &local_remote]);
    let auth = format!("http.extraHeader=Authorization: Bearer {token}");
    git(&["-c", &auth, "push", "origin", "main"]);

    let checked = get_json(&server, "/artifacts-git-check");
    assert_eq!(checked["fileText"], "from git\n");
    assert_eq!(checked["log"].as_array().unwrap().len(), 1);
    assert_eq!(checked["log"][0]["message"], "binding git commit");
    assert_eq!(checked["refs"]["head"]["target"], "refs/heads/main");
    assert_eq!(checked["refs"]["head"]["hash"], checked["log"][0]["hash"]);
    assert_eq!(checked["refs"]["refs"][0]["shortName"], "main");
    assert_eq!(checked["deleted"], true);

    let ai = get_json(&server, "/ai");
    assert_eq!(
        ai["wire"]["received"],
        json!({
            "action": "run",
            "model": "echo",
            "inputs": { "prompt": "hi" },
            "options": {}
        })
    );
    assert_eq!(
        ai["limit"],
        json!({
            "ok": false,
            "name": "UsageLimit",
            "message": "slow down",
            "code": "usage_limit",
            "status": 429,
            "resource": "neurons",
            "reason": "quota",
            "retryAt": "2026-12-18T00:00:00Z"
        })
    );

    for path in ["/subrequests", "/service-cap", "/connect"] {
        let results = get_json(&server, path);
        let results = results.as_array().expect("array");
        assert_eq!(results.len(), 3, "{path}");
        assert_eq!(results[0]["ok"], true, "{path}");
        assert_eq!(results[1]["ok"], true, "{path}");
        assert_eq!(results[2]["ok"], false, "{path}");
        assert_eq!(
            results[2]["message"], "Worker exceeded subrequest limit of 2",
            "{path}"
        );
    }
    for path in ["/ai-cap", "/do-fetch", "/do-rpc"] {
        let results = get_json(&server, path);
        let results = results.as_array().expect("array");
        assert_eq!(results.len(), 3, "{path}");
        assert_eq!(results[0]["ok"], true, "{path}");
        assert_eq!(results[1]["ok"], true, "{path}");
        assert_eq!(results[2]["ok"], false, "{path}");
        assert_eq!(
            results[2]["message"], "Worker exceeded subrequest limit of 2",
            "{path}"
        );
    }
}
