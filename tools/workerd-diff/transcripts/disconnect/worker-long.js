// Long-lived SSE ground truth (workerd 1.20261121.1): a handler streams
// one chunk per second for up to 60 s. The harness reads the first chunk,
// then destroys the socket (FIN close or RST abort) and records, per
// write, success or error and when; whether writer.closed settles; and
// when the handler ends relative to the disconnect. Mirrors the Void
// eventStream shape Outer apps use (TransformStream + writer errors end
// the stream; request.signal aborts it when the compat flag is on).
let long = null;
const freshLong = () => ({
  started: false, signalFired: false, writes: [], laps: 0,
  writerClosed: null, afterAwait: false, signalAtEnd: null, done: false,
});
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/state") return Response.json({ long });
    if (url.pathname === "/reset") {
      long = freshLong();
      return Response.json({ ok: true });
    }
    if (url.pathname === "/run-long") {
      const rec = (long = freshLong());
      const t0 = Date.now();
      const at = () => Date.now() - t0;
      rec.started = true;
      request.signal.addEventListener("abort", () => {
        rec.signalFired = true;
      });
      const { readable, writable } = new TransformStream();
      const writer = writable.getWriter();
      const enc = new TextEncoder();
      writer.closed.then(
        () => { rec.writerClosed = "resolved@" + at(); },
        (e) => { rec.writerClosed = "rejected@" + at() + ":" + (e && e.message ? e.message : String(e)); },
      );
      (async () => {
        try {
          for (let i = 0; i < 60; i++) {
            await new Promise((r) => setTimeout(r, 1000));
            try {
              await writer.write(enc.encode("tick" + i + "\n"));
              rec.writes.push([i, "ok", at()]);
            } catch (e) {
              rec.writes.push([i, "error@" + at() + ":" + (e && e.message ? e.message : String(e))]);
              break;
            }
            rec.laps = i + 1;
          }
        } finally {
          try { await writer.close(); } catch {}
          rec.afterAwait = true;
          rec.signalAtEnd = request.signal.aborted;
          rec.done = true;
        }
      })();
      return new Response(readable, { headers: { "content-type": "text/plain" } });
    }
    return new Response("not found", { status: 404 });
  },
};
