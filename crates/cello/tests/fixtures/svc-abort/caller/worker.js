// M1 ground-truth fixture (caller half): aborts its service-binding
// fetch 500 ms in, then reports what it saw plus the callee-side log the
// shared D1 database kept. Mirrors scripts/workerd-diff/transcripts/
// disconnect cases.svcAbort (flag off): rejected AbortError, code after
// runs, callee torn down with no signal row and no completion row.
const SCHEMA = `
CREATE TABLE IF NOT EXISTS log (k TEXT PRIMARY KEY, v TEXT);
`;

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const db = env.DB;
    await db.exec(SCHEMA);
    if (url.pathname === "/reset") {
      await db.exec("DELETE FROM log;");
      return Response.json({ ok: true });
    }
    if (url.pathname === "/state") {
      const rows = (
        await db.prepare("SELECT k, v FROM log").all()
      ).results;
      const log = Object.fromEntries(rows.map((r) => [r.k, r.v]));
      return Response.json({ log });
    }
    if (url.pathname === "/run") {
      const started = Date.now();
      const controller = new AbortController();
      setTimeout(() => controller.abort(), 500);
      let settled;
      try {
        const res = await env.CALLEE.fetch("https://svc/work", {
          signal: controller.signal,
        });
        settled = "resolved: " + (await res.text());
      } catch (e) {
        settled = "rejected: " + (e && e.message ? e.message : String(e));
      }
      const rows = (
        await db.prepare("SELECT k, v FROM log").all()
      ).results;
      return Response.json({
        settled,
        afterAwait: true,
        done: true,
        callee: Object.fromEntries(rows.map((r) => [r.k, r.v])),
        elapsedMs: Date.now() - started,
      });
    }
    return Response.json({ error: "not found" }, { status: 404 });
  },
};
