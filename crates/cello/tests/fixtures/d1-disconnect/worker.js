// D1 client-disconnect fixture (F10): a request loops D1 batches until a
// stop flag appears, so the harness can disconnect the client provably
// mid-loop and then check whether the in-flight batch completed and the
// handler ran to completion — the workerd behavior F10 reports missing.
const SCHEMA = `
CREATE TABLE IF NOT EXISTS lap (id INTEGER PRIMARY KEY AUTOINCREMENT, n INTEGER);
CREATE TABLE IF NOT EXISTS ctl (k TEXT PRIMARY KEY, v TEXT);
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
      await db.exec("DELETE FROM lap; DELETE FROM ctl;");
      return Response.json({ ok: true });
    }

    if (url.pathname === "/run") {
      await ensureDb(db);
      // One D1 batch per lap, the F10 shape: the harness disconnects this
      // request once laps are visible, then sets the stop flag. Workerd
      // lets the in-flight batch complete and the handler run on; every
      // lap and the done marker below must land either way.
      let laps = 0;
      for (;;) {
        await db.batch([
          db.prepare("INSERT INTO lap (n) VALUES (?)").bind(laps),
        ]);
        laps += 1;
        const stop = await db
          .prepare("SELECT v FROM ctl WHERE k = 'stop'")
          .first();
        if (stop !== null) break;
      }
      await db.batch([
        db.prepare("INSERT INTO ctl (k, v) VALUES ('done', '1')"),
      ]);
      return Response.json({ laps });
    }

    if (url.pathname === "/state") {
      await ensureDb(db);
      const laps = await db
        .prepare("SELECT count(*) AS n FROM lap")
        .first("n");
      const done = await db
        .prepare("SELECT v FROM ctl WHERE k = 'done'")
        .first();
      return Response.json({ laps, done: done !== null });
    }

    if (url.pathname === "/stop") {
      await ensureDb(db);
      await db
        .prepare("INSERT OR REPLACE INTO ctl (k, v) VALUES ('stop', '1')")
        .run();
      return Response.json({ ok: true });
    }

    return Response.json({ error: "not found" }, { status: 404 });
  },
};
