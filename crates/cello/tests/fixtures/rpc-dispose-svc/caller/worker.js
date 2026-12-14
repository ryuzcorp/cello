// Modified by Ryuz Corp (Cello): cross-isolate service RPC disposal fixture.
const SCHEMA = `
CREATE TABLE IF NOT EXISTS log (k TEXT PRIMARY KEY, v TEXT);
`;

const state = async (db) => {
  const rows = (await db.prepare("SELECT k, v FROM log").all()).results;
  return Object.fromEntries(rows.map((row) => [row.k, row.v]));
};

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const db = env.DB;
    await db.exec(SCHEMA);
    if (url.pathname === "/health") return new Response("ok");
    if (url.pathname === "/reset") {
      await db.exec("DELETE FROM log;");
      return Response.json({ ok: true });
    }
    if (url.pathname === "/run") {
      const id = url.searchParams.get("id") ?? "cross";
      const promise = env.CALLEE.slow(id, 600);
      const disposeType = typeof promise[Symbol.dispose];
      // Wait until the callee's work has started, so the abort cancels real
      // pending I/O instead of racing the dispatch.
      let started = false;
      for (let i = 0; i < 100; i++) {
        if ((await state(db)).start === id) {
          started = true;
          break;
        }
        await new Promise((resolve) => setTimeout(resolve, 10));
      }
      promise[Symbol.dispose]();
      let after;
      try {
        after = { ok: await promise };
      } catch (error) {
        after = { error: { name: error?.name, message: error?.message } };
      }
      // Let the callee's original 600 ms sleep finish if it was not canceled.
      await new Promise((resolve) => setTimeout(resolve, 800));
      return Response.json({
        id,
        started,
        disposeType,
        after,
        log: await state(db),
      });
    }
    return new Response("not found", { status: 404 });
  },
};
