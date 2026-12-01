// Outgoing-fetch client-disconnect fixture: /run awaits a slow
// same-origin subrequest, so the harness can disconnect the client
// provably mid-fetch and then check whether the fetch still resolved
// and the handler ran to completion — the workerd behavior the
// transcript in scripts/workerd-diff/transcripts/disconnect pins
// (fetch case: resolves with the upstream body, signal silent there).
const SCHEMA = `
CREATE TABLE IF NOT EXISTS run (k TEXT PRIMARY KEY, v TEXT);
`;

const ensureDb = async (db) => {
  await db.exec(SCHEMA);
};

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const db = env.DB;

    if (url.pathname === "/setup") {
      await ensureDb(db);
      await db.exec("DELETE FROM run;");
      return Response.json({ ok: true });
    }

    if (url.pathname === "/slow") {
      await new Promise((r) => setTimeout(r, 2000));
      return new Response("slow-body");
    }

    if (url.pathname === "/run") {
      await ensureDb(db);
      let signalFired = false;
      request.signal.addEventListener("abort", () => { signalFired = true; });
      await db
        .prepare("INSERT OR REPLACE INTO run (k, v) VALUES ('started', '1')")
        .run();
      let body = null;
      try {
        const res = await fetch(new URL("/slow", url));
        body = await res.text();
      } catch (e) {
        body = "ERROR:" + String((e && e.message) || e);
      }
      await db
        .prepare("INSERT OR REPLACE INTO run (k, v) VALUES ('done', '1')")
        .run();
      await db
        .prepare("INSERT OR REPLACE INTO run (k, v) VALUES ('body', ?)")
        .bind(body)
        .run();
      await db
        .prepare("INSERT OR REPLACE INTO run (k, v) VALUES ('signal', ?)")
        .bind(String(signalFired))
        .run();
      await db
        .prepare("INSERT OR REPLACE INTO run (k, v) VALUES ('signalAtEnd', ?)")
        .bind(String(request.signal.aborted))
        .run();
      return Response.json({ body });
    }

    if (url.pathname === "/state") {
      await ensureDb(db);
      const get = async (k) =>
        await db.prepare("SELECT v FROM run WHERE k = ?").bind(k).first("v");
      return Response.json({
        started: (await get("started")) !== null,
        done: (await get("done")) !== null,
        body: await get("body"),
        signal: await get("signal"),
        signalAtEnd: await get("signalAtEnd"),
      });
    }

    return Response.json({ error: "not found" }, { status: 404 });
  },
};
