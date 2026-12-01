// T ground-truth fixture: a caller mid-DO-call at shutdown. /run awaits
// a 60 s cell sleep; SIGTERM must tear the whole subtree down (caller and
// callee take the shutdown branch) so the node exits promptly instead of
// pinning the isolate on the surviving sleep. D1 only records readiness —
// `started` from the caller, `slow` from inside the callee's sleep — and
// the prompt exit is the assertion.
import { DurableObject } from "cloudflare:workers";

const SCHEMA = `
CREATE TABLE IF NOT EXISTS ctl (k TEXT PRIMARY KEY, v TEXT);
`;

export class Cell extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.env = env;
  }
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/slow") {
      // Proves the callee is inside its sleep: SIGTERM must land after
      // this write, so the shutdown teardown (not a vacuous early stop)
      // is what ends the node.
      await this.env.DB.prepare(
        "INSERT OR REPLACE INTO ctl (k, v) VALUES ('slow', '1')"
      ).run();
      await new Promise((r) => setTimeout(r, 60000));
      return new Response("slow-done");
    }
    return new Response("cell-ok");
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const db = env.DB;
    await db.exec(SCHEMA);
    if (url.pathname === "/reset") {
      await db.exec("DELETE FROM ctl;");
      return Response.json({ ok: true });
    }
    if (url.pathname === "/state") {
      const started = await db
        .prepare("SELECT v FROM ctl WHERE k = 'started'")
        .first("v");
      const slow = await db
        .prepare("SELECT v FROM ctl WHERE k = 'slow'")
        .first("v");
      return Response.json({ started: started !== null, slow: slow !== null });
    }
    if (url.pathname === "/run") {
      await db
        .prepare("INSERT OR REPLACE INTO ctl (k, v) VALUES ('started', '1')")
        .run();
      const id = env.CELL.idFromName("shutdown-child");
      // No AbortSignal: nothing names this call from JavaScript. Only the
      // shutdown publish reaches the callee.
      const res = await env.CELL.get(id).fetch("https://cell/slow");
      return new Response("run-done: " + (await res.text()));
    }
    return Response.json({ error: "not found" }, { status: 404 });
  },
};
