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
