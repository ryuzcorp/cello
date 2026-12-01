// Long-lived SSE client-disconnect fixture: /run-long streams one chunk
// per second for up to 60 s. The harness reads the first chunk, then
// destroys the client socket. Every event lands in D1 as it happens —
// per-tick results, the writer.close outcome, the abort signal — so the
// test can observe a parked stream, not just a finished one. The fixture
// declares compatibility date 2026-09-01, like the Outer SSE guide, so
// `request.signal` stays silent (upstream `enable_request_signal` is
// default-on only for dates >= 2026-11-17). Reference behavior and bound:
// scripts/workerd-diff/transcripts/disconnect (long cases) — workerd
// itself never errors or ends the flag-off stream after the disconnect.
const SCHEMA = `
CREATE TABLE IF NOT EXISTS run (k TEXT PRIMARY KEY, v TEXT);
`;

const ensureDb = async (db) => {
  await db.exec(SCHEMA);
};

const put = async (db, k, v) => {
  await db
    .prepare("INSERT OR REPLACE INTO run (k, v) VALUES (?, ?)")
    .bind(k, v)
    .run();
};

// One row per tick: every tick sharing the single 'tick' primary key
// meant the second successful write violated the constraint, its error
// record violated it again, and the loop died silently with one tick.
const tickKey = (i) => 'tick:' + String(i).padStart(3, '0');
const appendTick = async (db, i, outcome) => {
  await db
    .prepare('INSERT OR REPLACE INTO run (k, v) VALUES (?, ?)')
    .bind(tickKey(i), JSON.stringify([i, outcome]))
    .run();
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

    if (url.pathname === "/run-long") {
      await ensureDb(db);
      request.signal.addEventListener("abort", () => {
        put(db, "signal", "true").catch(() => {});
      });
      const { readable, writable } = new TransformStream();
      const writer = writable.getWriter();
      const enc = new TextEncoder();
      writer.closed.then(
        () => { put(db, "writerClosed", "resolved").catch(() => {}); },
        (e) => { put(db, "writerClosed", "rejected:" + (e && e.message ? e.message : String(e))).catch(() => {}); },
      );
      // Floating pump, like every SSE producer: the handler returns the
      // response at once, and the loop below feeds it. Awaiting the loop
      // before returning would hold the response head until the stream
      // ends — no chunk would ever reach the client mid-stream.
      (async () => {
        try {
          for (let i = 0; i < 60; i++) {
            await new Promise((r) => setTimeout(r, 1000));
            try {
              await writer.write(enc.encode("tick" + i + "\n"));
              await appendTick(db, i, "ok");
            } catch (e) {
              await appendTick(db, i, "error:" + (e && e.message ? e.message : String(e)));
              break;
            }
          }
        } finally {
          try { await writer.close(); } catch {}
          await put(db, "done", "1");
          await put(db, "signalAtEnd", String(request.signal.aborted));
        }
      })().catch(() => {});
      return new Response(readable, { headers: { "content-type": "text/plain" } });
    }

    if (url.pathname === "/state") {
      await ensureDb(db);
      const get = async (k) =>
        await db.prepare("SELECT v FROM run WHERE k = ?").bind(k).first("v");
      const allTicks = async () =>
        (await db.prepare("SELECT v FROM run WHERE k LIKE 'tick:%' ORDER BY k").all()).results.map((r) => JSON.parse(r.v));
      return Response.json({
        done: (await get("done")) !== null,
        ticks: await allTicks(),
        signal: await get("signal"),
        writerClosed: await get("writerClosed"),
        signalAtEnd: await get("signalAtEnd"),
      });
    }

    return Response.json({ error: "not found" }, { status: 404 });
  },
};
