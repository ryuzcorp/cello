// L1 ground-truth fixture: no waitUntil before the disconnect. The
// client goes away during the sleep, then the handler registers
// background work through both the `ctx` method and the imported
// function. workerd accepts and runs both (flag off); the done marker
// lands only after the handler settles, the work markers once the
// background work itself finishes.
import { waitUntil as importedWaitUntil } from "cloudflare:workers";

const SCHEMA = `
CREATE TABLE IF NOT EXISTS ctl (k TEXT PRIMARY KEY, v TEXT);
CREATE TABLE IF NOT EXISTS lap (n INTEGER PRIMARY KEY);
`;

const put = async (db, k, v) => {
  await db
    .prepare("INSERT OR REPLACE INTO ctl (k, v) VALUES (?, ?)")
    .bind(k, v)
    .run();
};

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    const db = env.DB;
    await db.exec(SCHEMA);
    if (url.pathname === "/reset") {
      await db.exec("DELETE FROM ctl; DELETE FROM lap;");
      return Response.json({ ok: true });
    }
    if (url.pathname === "/state") {
      const get = async (k) =>
        await db.prepare("SELECT v FROM ctl WHERE k = ?").bind(k).first("v");
      return Response.json({
        started: (await get("started")) !== null,
        done: (await get("done")) !== null,
        wuCtx: (await get("wu-ctx")) !== null,
        wuImported: (await get("wu-imported")) !== null,
        ctxAccepted: await get("ctxAccepted"),
        importedAccepted: await get("importedAccepted"),
        ctxError: await get("wu-ctx-error"),
        importedError: await get("wu-imported-error"),
      });
    }
    if (url.pathname === "/run") {
      await put(db, "started", "1");
      // The disconnect lands here: no waitUntil registered yet.
      await new Promise((r) => setTimeout(r, 2000));
      let ctxAccepted = false;
      let importedAccepted = false;
      try {
        ctx.waitUntil(
          (async () => {
            await new Promise((r) => setTimeout(r, 500));
            await put(db, "wu-ctx", "1");
          })(),
        );
        ctxAccepted = true;
      } catch (e) {
        await put(db, "wu-ctx-error", String((e && e.message) || e));
      }
      try {
        importedWaitUntil(
          (async () => {
            await new Promise((r) => setTimeout(r, 500));
            await put(db, "wu-imported", "1");
          })(),
        );
        importedAccepted = true;
      } catch (e) {
        await put(db, "wu-imported-error", String((e && e.message) || e));
      }
      await put(db, "ctxAccepted", String(ctxAccepted));
      await put(db, "importedAccepted", String(importedAccepted));
      await put(db, "done", "1");
      return Response.json({ ok: true });
    }
    return Response.json({ error: "not found" }, { status: 404 });
  },
};
