// Client-disconnect ground truth: D1 batch loop (workerd 1.20261121.1).
// A request loops 20000 single-statement batches (~5.5 s locally) while a
// second connection polls /state. Local `serve` serializes the poll behind
// the loop, so the disconnect lands by timing: the harness destroys the
// client socket 1500 ms after dispatching /run-d1, while the loop's own
// lap timestamps (lap-0/5000/10000/15000) prove it was mid-loop. The final
// /state shows whether every batch still committed.
let d1 = { started: false, signalFired: false, settled: null, laps: 0, done: false, doneMarker: null, signalAtEnd: null };
let log = [];
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/state") return Response.json({ d1, log });
    if (url.pathname === "/run-d1") {
      const db = env.DB;
      d1 = { started: true, signalFired: false, settled: null, laps: 0, done: false, doneMarker: null, signalAtEnd: null };
      log = [["run-start", Date.now()]];
      request.signal.addEventListener("abort", () => { d1.signalFired = true; });
      try {
        await db.exec("CREATE TABLE IF NOT EXISTS lap (id INTEGER PRIMARY KEY AUTOINCREMENT, n INTEGER)");
        await db.exec("DELETE FROM lap");
        for (let i = 0; i < 20000; i++) {
          await db.batch([db.prepare("INSERT INTO lap (n) VALUES (?)").bind(i)]);
          d1.laps = i + 1;
          if (i % 5000 === 0) log.push(["lap-" + i, Date.now()]);
        }
        d1.settled = "resolved";
      } catch (e) { d1.settled = "rejected: " + (e && e.message ? e.message : String(e)); }
      d1.signalAtEnd = request.signal.aborted;
      try {
        await db.batch([db.prepare("INSERT INTO lap (n) VALUES (?)").bind(-1)]);
        d1.doneMarker = "present";
      } catch (e) { d1.doneMarker = "rejected: " + (e && e.message ? e.message : String(e)); }
      d1.done = true;
      return new Response("d1-done");
    }
    return new Response("not found", { status: 404 });
  },
};
