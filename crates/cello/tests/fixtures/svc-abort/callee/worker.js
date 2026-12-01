// M1 ground-truth fixture: the caller aborts its service-binding fetch
// 500 ms in. The callee logs start, its incoming signal, and completion
// into the shared D1 database, which outlives the torn-down invocation so
// the test can read it after the abort. workerd (flag off): caller
// rejects AbortError and runs on; callee torn down with no signal and no
// completion. Flag on: the callee signal fires, still no completion.
const SCHEMA = `
CREATE TABLE IF NOT EXISTS log (k TEXT PRIMARY KEY, v TEXT);
`;

const put = async (db, k, v) => {
  await db
    .prepare("INSERT OR REPLACE INTO log (k, v) VALUES (?, ?)")
    .bind(k, v)
    .run();
};

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const db = env.DB;
    await db.exec(SCHEMA);
    if (url.pathname === "/reset") {
      await db.exec("DELETE FROM log;");
      return Response.json({ ok: true });
    }
    if (url.pathname === "/work") {
      const at = Date.now();
      await put(db, "start", String(at));
      request.signal.addEventListener("abort", () => {
        put(db, "signal", "true").catch(() => {});
      });
      await new Promise((r) => setTimeout(r, 2000));
      await put(db, "after", "true");
      await put(db, "abortedAtEnd", String(request.signal.aborted));
      return new Response("svc-body");
    }
    return Response.json({ error: "not found" }, { status: 404 });
  },
};
