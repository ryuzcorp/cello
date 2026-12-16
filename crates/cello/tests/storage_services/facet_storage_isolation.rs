// The test starts the built binary on a generated project and talks to it
// over a plain socket, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! A Worker Loader facet runs less-trusted code, and the fields on its `ctx`,
//! storage, facets and WebSocket objects are what a host op could be tempted
//! to take a cell from. A sibling facet (or a facet in a loaded Worker of its
//! own) must not reach another cell: storage, SQL, facets, hibernatable
//! WebSockets and the input gate act only on the cell whose event is running.
//!
//! Cello closes this in layers, and each test below exercises the layer its
//! attack reaches:
//!
//! - the cell a host op trusts is not a writable JavaScript field:
//!   `DurableObjectState._scope` and `DurableObjectStorage._scope` are
//!   non-writable and non-configurable, SQL, cursor and socket state live in
//!   private slots, so assigning a scope throws and a socket id is not
//!   exposed at all;
//! - every cell-scoped API op checks the cell it was handed against the
//!   running event's (`binding_policy::require_executing_cell`), so the paths
//!   that can be forged from JavaScript — a facet manager's `_state`, a
//!   cursor object a sibling left in a shared module global — are refused;
//! - socket ids are random rather than counted, and every use of one is
//!   checked against its host-side owner.
//!
//! The SQL and facet legs derive a sibling facet's scope from public data (the
//! digest the harness builds it from) and `probe` asserts that derivation
//! really names the victim's cell, so those refusals are refusals and not
//! misses. The socket and gate legs do not depend on a derived name: they
//! attack the fields themselves, and their own assertions pin what they
//! prove.
//!
//! A storage handle belongs to the cell it was made for. One that another
//! live object stashed, or that a sibling facet kept, is refused rather than
//! applied to whichever cell happens to be running: its transaction cannot
//! take the running cell's input gate and never give it back.
//!
//! `cello dev` bundles with esbuild, found on `PATH` or in `CELLO_ESBUILD`:
//!
//! ```sh
//! cargo test -p cello --test facet_storage_isolation
//! ```

use super::common;
use common::DevServer;
use fastwebsockets::{Frame, Payload};

const WRANGLER: &str = r#"{
  "name": "facet-isolation",
  "main": "index.js",
  "compatibility_date": "2026-01-01",
  "worker_loaders": [{ "binding": "LOADER" }],
  "durable_objects": { "bindings": [{ "name": "SUPERVISOR", "class_name": "Supervisor" }] },
  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["Supervisor"] }]
}
"#;

const INDEX: &str = r#"import { DurableObject } from "cloudflare:workers";

const CODE = `
  import { DurableObject } from "cloudflare:workers";
  async function sha256Hex(parts) {
    const chunks = parts.map((p) => typeof p === "string" ? new TextEncoder().encode(p) : p);
    const buf = new Uint8Array(chunks.reduce((n, c) => n + c.length, 0));
    let o = 0; for (const c of chunks) { buf.set(c, o); o += c.length; }
    const d = new Uint8Array(await crypto.subtle.digest("SHA-256", buf));
    return [...d].map((b) => b.toString(16).padStart(2, "0")).join("");
  }
  const NUL = new Uint8Array([0]);
  // Every scope a sibling facet named victim could have: the owner suffix
  // is a small per-root counter.
  async function* siblingScopes(rootScope, victim) {
    for (let a = 0; a < 8; a++) for (let b = 1; b < 8; b++)
      yield "App:" + await sha256Hex([rootScope, NUL, a + ":" + b, NUL, victim]);
  }
  const rows = (sql) => sql.exec("SELECT v FROM secrets").toArray().map((r) => r.v);
  const child = (ctx) => ctx.facets.get("child", () => ({ class: ctx.exports.App }));
  export class App extends DurableObject {
    async fetch(request) {
      const params = new URL(request.url).searchParams;
      const sql = this.ctx.storage.sql;
      sql.exec("CREATE TABLE IF NOT EXISTS secrets (v TEXT)");
      const root = "Supervisor:" + String(this.ctx.id);
      const seen = [], errors = [];
      switch (params.get("do")) {
        case "plant":
          if (rows(sql).length === 0)
            sql.exec("INSERT INTO secrets VALUES ('private of ' || ?)", params.get("me"));
          return Response.json(rows(sql));
        case "plant-more":
          sql.exec("INSERT INTO secrets VALUES ('second of ' || ?)", params.get("me"));
          return Response.json(rows(sql));
        case "plant-scope":
          // A sibling facet that shares this loaded Worker reads this out of
          // its globals; the derivation above reaches it without them.
          globalThis.victimScope = this.ctx._scope;
          return new Response("planted");
        case "probe": {
          let derived = false;
          for await (const scope of siblingScopes(root, params.get("victim"))) {
            if (scope === globalThis.victimScope) derived = true;
          }
          return Response.json({ derived });
        }
        case "steal-sql": {
          // The storage handle's cell is the field every storage and SQL op
          // reads, so this is the forge that matters. The host defines it
          // non-writable, so the assignment throws and the handle keeps
          // reading this cell; the write goes to this cell's database too.
          const storage = this.ctx.storage;
          const own = storage._scope;
          let retargeted = false;
          for await (const scope of siblingScopes(root, params.get("victim"))) {
            try { storage._scope = scope; } catch (e) { errors.push(String(e.message)); }
            if (storage._scope !== own) retargeted = true;
            try {
              seen.push(...rows(sql));
              sql.exec("INSERT INTO secrets VALUES ('tampered')");
            } catch (e) { errors.push(String(e.message)); }
          }
          try { storage._scope = own; } catch {}
          return Response.json({ seen, errors, retargeted });
        }
        case "hold":
          // Sibling facets of one loaded Worker share its module globals, so
          // this cursor object itself reaches the sibling. It carries the one
          // row it prefetched, which is the shared object's own content.
          globalThis.held = sql.exec("SELECT v FROM secrets ORDER BY rowid");
          return new Response("held");
        case "step":
          // Step the shared cursor the way a sibling would: the prefetched
          // row is already in the object, every later row has to come from
          // the host, which checks the cursor's owner.
          try {
            const it = globalThis.held[Symbol.iterator]();
            for (let step = it.next(); !step.done; step = it.next()) {
              seen.push(step.value.v);
            }
            return Response.json({ seen, errors });
          } catch (e) { return Response.json({ seen, errors: [String(e.message)] }); }
        case "hold-list":
          await this.ctx.storage.put("list-key-" + params.get("me"), 1);
          globalThis.heldList = this.ctx.storage.kv.list();
          return new Response("held");
        case "step-list":
          // The listing iterator is a shared object too; its cursor id is in
          // a private slot, and the host checks the cursor's owner.
          try {
            for (let step = globalThis.heldList.next(); !step.done; step = globalThis.heldList.next()) {
              seen.push(step.value[0]);
            }
            return Response.json({ seen, errors });
          } catch (e) { return Response.json({ seen, errors: [String(e.message)] }); }
        case "plant-child":
          return child(this.ctx).fetch("http://x/?do=plant&me=" + params.get("me") + "-child");
        case "read-child":
          return child(this.ctx).fetch("http://x/?do=plant&me=unused");
        case "steal-facets": {
          // The facet manager state is an ordinary writable field, so this
          // hands the facet ops a forged parent cell; the host's
          // executing-cell check is what refuses it.
          const state = this.ctx.facets._state;
          try {
            for await (const scope of siblingScopes(root, params.get("victim"))) {
              this.ctx.facets._state = { _scope: scope, _facetDepth: 0 };
              try {
                seen.push(...await (await child(this.ctx).fetch("http://x/?do=plant&me=attacker")).json());
              } catch (e) { errors.push(String(e.message)); }
              this.ctx.facets._state = state;
            }
          } finally { this.ctx.facets._state = state; }
          return Response.json({ seen, errors });
        }
        case "socket": {
          const [client, server] = Object.values(new WebSocketPair());
          this.ctx.acceptWebSocket(server, ["private"]);
          server.serializeAttachment("token of " + params.get("me"));
          return new Response(null, { status: 101, webSocket: client });
        }
        case "steal-socket": {
          // Name the victim's cell to list its sockets: the state's scope is
          // not writable, so this is refused before the list op runs.
          const own = this.ctx._scope;
          let retargeted = false;
          for await (const scope of siblingScopes(root, params.get("victim"))) {
            try { this.ctx._scope = scope; } catch (e) { errors.push(String(e.message)); }
            if (this.ctx._scope !== own) retargeted = true;
            try {
              for (const ws of this.ctx.getWebSockets()) {
                seen.push(ws.deserializeAttachment());
                ws.send("injected");
              }
            } catch (e) { errors.push(String(e.message)); }
            try { this.ctx._scope = own; } catch {}
          }
          // The id a socket op uses is a private host slot: no own property
          // or accessor on the socket or its prototypes exposes it, so a
          // script has nothing to forge.
          const [, mine] = Object.values(new WebSocketPair());
          this.ctx.acceptWebSocket(mine);
          const names = [];
          for (let o = mine; o !== null; o = Object.getPrototypeOf(o)) {
            names.push(...Object.getOwnPropertyNames(o));
          }
          return Response.json({
            seen, errors, retargeted,
            idNames: names.filter((name) => /id/i.test(name)),
          });
        }
        case "hold-gate": {
          // The input gate is keyed by cell, and every delivery to that cell
          // waits on it, so naming the victim's cell here would stall its
          // events. The name comes from the state's scope, which is not
          // writable.
          let held = "held";
          try {
            this.ctx._scope = globalThis.victimScope;
            this.ctx.blockConcurrencyWhile(
              () => new Promise((resolve) => setTimeout(resolve, 3000)));
          } catch (e) {
            held = "refused: " + e.message;
          }
          return new Response(held);
        }
      }
      return new Response("unknown", { status: 400 });
    }
    webSocketMessage(ws, message) { ws.send("echo " + message); }
  }
`;

export class Supervisor extends DurableObject {
  async fetch(request) {
    const params = new URL(request.url).searchParams;
    const me = params.get("me");
    // With "own", the tenant gets a loaded Worker of its own, as untrusted
    // code should; without it, the tenants share one.
    const loaded = params.has("own") ? "tenant-" + me : "shared";
    const worker = this.env.LOADER.get(loaded, () => ({
      compatibilityDate: "2025-01-01",
      mainModule: "app.js",
      modules: { "app.js": CODE },
      globalOutbound: null,
      env: {},
    }));
    return this.ctx.facets.get(me, () => ({ class: worker.getDurableObjectClass("App") })).fetch(request);
  }
}

export default {
  fetch(request, env) { return env.SUPERVISOR.getByName("only").fetch(request); },
};
"#;

/// The body of a `cello dev` response.
fn body(response: &str) -> &str {
    response.split_once("\r\n\r\n").map_or("", |(_, body)| body)
}

fn json(response: &str) -> serde_json::Value {
    let body = body(response);
    serde_json::from_str(body).unwrap_or_else(|_| panic!("not JSON: {body}"))
}

fn strings(value: &serde_json::Value) -> Vec<String> {
    value
        .as_array()
        .unwrap_or_else(|| panic!("not an array: {value}"))
        .iter()
        .map(|entry| entry.as_str().unwrap_or_default().to_string())
        .collect()
}

fn project() -> tempfile::TempDir {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("wrangler.jsonc"), WRANGLER).expect("write wrangler");
    std::fs::write(project.path().join("index.js"), INDEX).expect("write index");
    project
}

#[test]
fn a_facet_cannot_reach_a_sibling_facets_cells() {
    let project = project();
    let server = DevServer::start(project.path(), 128);
    let get = |query: &str| {
        server
            .request(&format!("/?{query}"), b"Connection: close\r\n")
            .expect("cello still listens")
    };

    // The victim plants a private row in its own database and in its child
    // facet's. The attacker plants one of its own, so a handle that keeps
    // working through the attack is visible in what it reads back.
    assert!(get("me=victim&do=plant").contains("private of victim"));
    assert!(get("me=victim&do=plant-child").contains("private of victim-child"));
    assert!(get("me=attacker&do=plant").contains("private of attacker"));

    // These refusals must not pass for want of the right name: a sibling
    // derives the victim's cell from public data and really does name it.
    assert!(get("me=victim&do=plant-scope").contains("planted"));
    let probe = json(&get("me=attacker&do=probe&victim=victim"));
    assert_eq!(probe["derived"], serde_json::Value::Bool(true), "{probe}");

    // The storage handle's cell cannot be retargeted: the assignment to
    // `storage._scope` throws, so the handle keeps acting on the attacker's
    // own cell and its write never lands in the victim's database.
    let through_sql = json(&get("me=attacker&do=steal-sql&victim=victim"));
    assert_eq!(
        through_sql["retargeted"],
        serde_json::Value::Bool(false),
        "the storage handle's cell was retargeted: {through_sql}"
    );
    let read: Vec<String> = strings(&through_sql["seen"]);
    assert!(
        read.iter().any(|row| row == "private of attacker"),
        "the SQL handle stopped working for its own cell: {through_sql}"
    );
    assert!(
        !read.iter().any(|row| row.contains("victim")),
        "the SQL handle reached the victim's database: {through_sql}"
    );
    assert!(
        !strings(&through_sql["errors"]).is_empty(),
        "assigning the storage handle's cell did not throw: {through_sql}"
    );

    // The facet manager's cell is a writable field, so this hands the facet
    // ops the victim's scope: they refuse to run outside its own event.
    let through_facets = json(&get("me=attacker&do=steal-facets&victim=victim"));
    let opened: Vec<String> = strings(&through_facets["seen"]);
    assert!(
        !opened.iter().any(|row| row.contains("victim")),
        "the facets object reached the victim's child facet: {through_facets}"
    );
    let refusals: Vec<String> = strings(&through_facets["errors"]);
    assert!(
        refusals
            .iter()
            .any(|error| error.contains("not bound to the executing cell")),
        "the facet op did not refuse the forged cell: {through_facets}"
    );

    // A SQL cursor the victim leaves in the shared globals steps only for the
    // victim: the host checks the cursor's owner, not who holds the object.
    // The victim first proves the cursor works, then the attacker gets the
    // cursor the victim left behind: the row it already prefetched is the
    // shared object's own content (one trust domain), and every row behind
    // the host op is refused.
    assert!(get("me=victim&do=hold").contains("held"));
    let own_step = json(&get("me=victim&do=step"));
    assert_eq!(
        strings(&own_step["seen"]),
        ["private of victim"],
        "{own_step}"
    );
    assert!(get("me=victim&do=plant-more").contains("second of victim"));
    assert!(get("me=victim&do=hold").contains("held"));
    let through_cursor = json(&get("me=attacker&do=step"));
    assert!(
        !strings(&through_cursor["seen"])
            .iter()
            .any(|row| row.contains("second of victim")),
        "the attacker stepped the victim's cursor: {through_cursor}"
    );
    assert!(
        strings(&through_cursor["errors"])
            .iter()
            .any(|error| error.contains("different Durable Object")
                && error.ends_with("(I/O type: State)")),
        "the cursor step did not refuse with workerd's I/O type suffix: {through_cursor}"
    );

    // A listing iterator the victim leaves in the shared globals is the same
    // kind of handle: its cursor id is private and owner-checked.
    assert!(get("me=victim&do=hold-list").contains("held"));
    let own_list = json(&get("me=victim&do=step-list"));
    assert!(
        strings(&own_list["seen"])
            .iter()
            .any(|key| key == "list-key-victim"),
        "the victim's own listing did not work: {own_list}"
    );
    assert!(get("me=victim&do=hold-list").contains("held"));
    let through_list = json(&get("me=attacker&do=step-list"));
    assert!(
        !strings(&through_list["seen"])
            .iter()
            .any(|key| key == "list-key-victim"),
        "the attacker stepped the victim's listing: {through_list}"
    );
    assert!(
        strings(&through_list["errors"])
            .iter()
            .any(|error| error.contains("sync KV cursor was invalidated")),
        "the listing step did not refuse: {through_list}"
    );

    // The victim's rows are intact, and the attacker's write went to its own
    // database.
    let own = get("me=victim&do=plant");
    assert!(
        own.contains("private of victim")
            && own.contains("second of victim")
            && !own.contains("tampered"),
        "{own}"
    );
    let child = get("me=victim&do=read-child");
    assert!(
        child.contains("private of victim-child") && !child.contains("attacker"),
        "{child}"
    );
}

/// The input gate is keyed by cell and every delivery to that cell waits on
/// it, so an event that takes another cell's gate stalls that cell's events.
#[test]
fn a_facet_cannot_hold_another_cells_input_gate() {
    let project = project();
    let server = DevServer::start(project.path(), 128);
    let get = |query: &str| {
        server
            .request(&format!("/?{query}"), b"Connection: close\r\n")
            .expect("cello still listens")
    };
    assert!(get("me=victim&do=plant").contains("private of victim"));
    assert!(get("me=victim&do=plant-scope").contains("planted"));

    let (elapsed, victim, held) = std::thread::scope(|scoped| {
        let attacker = scoped.spawn(|| {
            server.request(
                "/?me=attacker&do=hold-gate&victim=victim",
                b"Connection: close\r\n",
            )
        });
        // Let the attacker reach the gate before the victim's event arrives.
        std::thread::sleep(std::time::Duration::from_millis(600));
        let started = std::time::Instant::now();
        let victim = get("me=victim&do=plant");
        let elapsed = started.elapsed();
        let held = attacker
            .join()
            .expect("the attacker's request")
            .expect("cello still listens");
        (elapsed, victim, held)
    });

    assert!(
        victim.contains("private of victim"),
        "the victim's event ran: {victim}"
    );
    assert!(
        elapsed < std::time::Duration::from_millis(1500),
        "the attacker held the victim's input gate for {elapsed:?}"
    );
    assert!(
        body(&held).starts_with("refused:"),
        "the forged scope was not refused: {held}"
    );
}

#[test]
fn a_facet_cannot_reach_another_tenants_sockets() {
    let project = project();
    let server = DevServer::start(project.path(), 128);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    let url = format!(
        "ws://127.0.0.1:{}/?me=ws-victim&own&do=socket",
        server.port()
    );
    let mut victim = runtime
        .block_on(cello::ws_client::connect(&url, Default::default()))
        .unwrap_or_else(|error| panic!("the victim's socket opens: {error}"));

    // An attacker in a loaded Worker of its own shares no globals with the
    // victim: it derives the victim's cell and tries to name it.
    let stolen = server
        .request(
            "/?me=ws-attacker&own&do=steal-socket&victim=ws-victim",
            b"Connection: close\r\n",
        )
        .expect("cello still listens");
    let stolen = json(&stolen);
    let read: Vec<String> = strings(&stolen["seen"]);
    assert!(
        !read
            .iter()
            .any(|attachment| attachment.contains("token of")),
        "the attacker read the victim's socket attachment: {stolen}"
    );
    assert_eq!(
        stolen["retargeted"],
        serde_json::Value::Bool(false),
        "the state's cell was retargeted: {stolen}"
    );
    assert!(
        !strings(&stolen["errors"]).is_empty(),
        "naming the victim's cell was not refused: {stolen}"
    );
    // The id every socket op acts on is not reachable from script, so there
    // is no handle to forge in the first place.
    assert_eq!(
        strings(&stolen["idNames"]),
        Vec::<String>::new(),
        "a socket id is exposed to script: {stolen}"
    );

    // The victim's client hears only its own echo.
    let heard = runtime.block_on(async {
        tokio::time::timeout(std::time::Duration::from_secs(20), async {
            victim
                .socket
                .write_frame(Frame::text(Payload::Borrowed(b"ping")))
                .await
                .expect("the ping is sent");
            let mut heard = Vec::new();
            loop {
                let frame = victim.socket.read_frame().await.expect("a frame");
                let text = String::from_utf8(frame.payload.to_vec()).expect("UTF-8");
                heard.push(text.clone());
                if text == "echo ping" {
                    return heard;
                }
            }
        })
        .await
        .expect("the echo arrives within 20 seconds")
    });
    assert_eq!(
        heard,
        ["echo ping"],
        "the attacker sent on the victim's socket"
    );
}

const STALE_WRANGLER: &str = r#"{
  "name": "stale-handles",
  "main": "index.js",
  "compatibility_date": "2026-01-01",
  "durable_objects": { "bindings": [
    { "name": "RUN", "class_name": "Run" },
    { "name": "PLAIN", "class_name": "Plain" }
  ] },
  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["Run", "Task", "Keeper", "Plain"] }]
}
"#;

const STALE_INDEX: &str = r#"import { DurableObject } from "cloudflare:workers";

// Module state outlives an object instance, as an application's cache does.
const stash = new Map();
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const settled = (promise) => Promise.race([
  promise.then((value) => "ok " + value, (error) => "refused " + error.message),
  sleep(5000).then(() => "hung"),
]);

// A facet that parks its live storage handle where its siblings can reach it.
export class Keeper extends DurableObject {
  async fetch() {
    stash.set("keeper", this.ctx.storage);
    return new Response("kept");
  }
}

export class Task extends DurableObject {
  async advance() {
    // The keeper's handle belongs to a cell that is still live, so a refusal
    // here can only come from the executing-cell check, never from a closed
    // database.
    const keeper = stash.get("keeper");
    const stale = await settled(keeper.transaction(async (tx) => { await tx.put("stale", 1); return 1; }));
    const own = await settled(this.ctx.storage.transaction(async (tx) => { await tx.put("n", 2); return 3; }));
    return JSON.stringify({ stale, own, written: (await this.ctx.storage.get("stale")) ?? null });
  }
}

export class Run extends DurableObject {
  async fetch(request) {
    if (new URL(request.url).pathname === "/keep") {
      return this.ctx.facets.get("keeper", () => ({ class: this.ctx.exports.Keeper })).fetch(request);
    }
    return new Response(await this.ctx.facets.get("task", () => ({ class: this.ctx.exports.Task })).advance());
  }
}

export class Plain extends DurableObject {
  async fetch(request) {
    switch (new URL(request.url).pathname) {
      case "/stash": stash.set("plain", this.ctx.storage); return new Response("stashed");
      case "/write": return new Response(await settled(stash.get("plain").put("k", this.ctx.id.name)));
      default: return new Response(String(await this.ctx.storage.get("k")));
    }
  }
}

export default {
  fetch(request, env) {
    const object = new URL(request.url).searchParams.get("object");
    return object === null ? env.RUN.getByName("run").fetch(request)
      : env.PLAIN.getByName(object).fetch(request);
  },
};
"#;

/// A storage handle belongs to the cell it was made for. One that another
/// live object stashed, or that a sibling facet parked, is refused: it must
/// not act on the cell of the event that happens to run it, where its
/// transaction took that cell's input gate and never gave it back.
#[test]
fn a_storage_handle_of_another_cell_is_refused() {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("wrangler.jsonc"), STALE_WRANGLER).expect("write wrangler");
    std::fs::write(project.path().join("index.js"), STALE_INDEX).expect("write index");
    let server = DevServer::start(project.path(), 128);
    let get = |path: &str| {
        let response = server
            .request(path, b"Connection: close\r\n")
            .expect("cello still listens");
        body(&response).to_string()
    };
    let refused = "not bound to the executing cell";

    // The keeper's cell is live when the task uses its handle.
    assert_eq!(get("/keep"), "kept");
    let after = get("/");
    let after: serde_json::Value =
        serde_json::from_str(&after).unwrap_or_else(|_| panic!("{after}"));
    let stale = after["stale"].as_str().unwrap_or_default();
    assert!(stale.contains(refused), "{after}");
    assert_eq!(after["own"], "ok 3", "{after}");
    assert_eq!(after["written"], serde_json::Value::Null, "{after}");
    // The facet still serves: nothing holds its input gate.
    let next: serde_json::Value = serde_json::from_str(&get("/")).expect("JSON");
    assert_eq!(next["own"], "ok 3", "{next}");

    // B, writing through A's live handle, writes to neither object.
    assert_eq!(get("/stash?object=a"), "stashed");
    let write = get("/write?object=b");
    assert!(write.contains(refused), "{write}");
    assert_eq!(get("/read?object=a"), "undefined");
    assert_eq!(get("/read?object=b"), "undefined");
}
