// Ground-truth probe round 3 (boots from workerd.capnp so loopback fetch
// is allowed): timer, DO RPC, and outgoing fetch under client disconnect.
const fresh = () => ({
  started: false, signalFired: false, settled: null, afterAwait: false,
  signalAtEnd: null, laps: 0, done: false,
});
import { waitUntil as importedWaitUntil } from "cloudflare:workers";
let state = { timer: fresh(), rpc: fresh(), fetch: fresh(), stream: fresh(), svc: fresh(), late: fresh() };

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
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    if (url.pathname === "/state") return Response.json(state);
    if (url.pathname === "/reset") {
      state = { timer: fresh(), rpc: fresh(), fetch: fresh(), stream: fresh(), svc: fresh(), late: fresh() };
      await env.SVC.fetch("https://svc/reset");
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
    if (url.pathname === "/run-latewait") {
      // No waitUntil before the disconnect: the client goes away during
      // the sleep, then the handler registers background work. Both the
      // ctx method and the imported function are recorded: accepted and
      // run, or rejected and how.
      const rec = state.late;
      rec.started = true;
      try {
        await new Promise((r) => setTimeout(r, 2000));
        rec.settled = "resolved";
      } catch (e) { rec.settled = "rejected: " + (e && e.message ? e.message : String(e)); }
      rec.afterAwait = true;
      try {
        ctx.waitUntil((async () => {
          await new Promise((r) => setTimeout(r, 500));
          rec.wuCtx = true;
        })());
        rec.wuCtxAccepted = true;
      } catch (e) { rec.wuCtxAccepted = "threw: " + (e && e.message ? e.message : String(e)); }
      try {
        importedWaitUntil((async () => {
          await new Promise((r) => setTimeout(r, 500));
          rec.wuImported = true;
        })());
        rec.wuImportedAccepted = true;
      } catch (e) { rec.wuImportedAccepted = "threw: " + (e && e.message ? e.message : String(e)); }
      rec.done = true;
      return new Response("latewait-done");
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
    if (url.pathname === "/run-svcabort") {
      // No client disconnect here: the handler itself aborts its
      // service-binding subrequest 500 ms in and records what the
      // caller sees plus the callee-side log on a second call.
      const rec = state.svc;
      rec.started = true;
      request.signal.addEventListener("abort", () => { rec.signalFired = true; });
      const controller = new AbortController();
      setTimeout(() => controller.abort(), 500);
      try {
        const res = await env.SVC.fetch("https://svc/work", { signal: controller.signal });
        rec.settled = "resolved: " + (await res.text());
      } catch (e) { rec.settled = "rejected: " + (e && e.message ? e.message : String(e)); }
      rec.afterAwait = true;
      rec.signalAtEnd = request.signal.aborted;
      rec.done = true;
      const svcLog = await (await env.SVC.fetch("https://svc/log")).json();
      return Response.json({ caller: rec, callee: svcLog });
    }
    return new Response("not found", { status: 404 });
  },
};
