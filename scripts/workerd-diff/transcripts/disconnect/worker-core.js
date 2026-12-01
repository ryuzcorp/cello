// Ground-truth probe round 3 (boots from workerd.capnp so loopback fetch
// is allowed): timer, DO RPC, and outgoing fetch under client disconnect.
const fresh = () => ({
  started: false, signalFired: false, settled: null, afterAwait: false,
  signalAtEnd: null, laps: 0, done: false,
});
let state = { timer: fresh(), rpc: fresh(), fetch: fresh(), stream: fresh() };

export class Sleeper {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/slow") {
      await new Promise((r) => setTimeout(r, 2000));
      return new Response("slow-done");
    }
    return new Response("sleeper-ok");
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/state") return Response.json(state);
    if (url.pathname === "/reset") {
      state = { timer: fresh(), rpc: fresh(), fetch: fresh(), stream: fresh() };
      return Response.json({ ok: true });
    }
    if (url.pathname === "/run-timer") {
      const rec = state.timer;
      rec.started = true;
      request.signal.addEventListener("abort", () => { rec.signalFired = true; });
      try {
        await new Promise((r) => setTimeout(r, 2000));
        rec.settled = "resolved";
      } catch (e) { rec.settled = "rejected: " + (e && e.message ? e.message : String(e)); }
      rec.afterAwait = true;
      rec.signalAtEnd = request.signal.aborted;
      rec.done = true;
      return new Response("timer-done");
    }
    if (url.pathname === "/run-rpc") {
      const rec = state.rpc;
      rec.started = true;
      request.signal.addEventListener("abort", () => { rec.signalFired = true; });
      try {
        const id = env.SLEEPER.idFromName("probe");
        const res = await env.SLEEPER.get(id).fetch("https://do/slow");
        rec.settled = "resolved: " + (await res.text());
      } catch (e) { rec.settled = "rejected: " + (e && e.message ? e.message : String(e)); }
      rec.afterAwait = true;
      rec.signalAtEnd = request.signal.aborted;
      rec.done = true;
      return new Response("rpc-done");
    }
    if (url.pathname === "/run-fetch") {
      const rec = state.fetch;
      rec.started = true;
      request.signal.addEventListener("abort", () => { rec.signalFired = true; });
      try {
        const res = await fetch(env.HELPER + "/slow");
        rec.settled = "resolved: " + (await res.text());
      } catch (e) { rec.settled = "rejected: " + (e && e.message ? e.message : String(e)); }
      rec.afterAwait = true;
      rec.signalAtEnd = request.signal.aborted;
      rec.done = true;
      return new Response("fetch-done");
    }
    if (url.pathname === "/run-stream") {
      const rec = state.stream;
      const gap = Number(url.searchParams.get("gap") || "5000");
      const count = Number(url.searchParams.get("n") || "3");
      rec.started = true;
      request.signal.addEventListener("abort", () => { rec.signalFired = true; });
      const { readable, writable } = new TransformStream();
      const writer = writable.getWriter();
      const enc = new TextEncoder();
      (async () => {
        try {
          // Sparse by default (gap=5000, n=3): the tail fits the void.
          // Dense when asked (gap=200, n=25): writes drive detection.
          for (let i = 0; i < count; i++) {
            if (i > 0) await new Promise((r) => setTimeout(r, gap));
            await writer.write(enc.encode("tick" + i + "\n"));
            rec.laps = i + 1;
          }
          await writer.close();
          rec.settled = "closed";
        } catch (e) { rec.settled = "rejected: " + (e && e.message ? e.message : String(e)); }
        rec.afterAwait = true;
        rec.signalAtEnd = request.signal.aborted;
        rec.done = true;
      })();
      return new Response(readable, { headers: { "content-type": "text/plain" } });
    }
    return new Response("not found", { status: 404 });
  },
};
