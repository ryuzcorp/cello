// Client-disconnect ground truth: Durable Object handler awaiting a timer
// (workerd 1.20261121.1). The harness destroys the client socket 1 s into
// a 5 s sleep and samples /events: the timer must still resolve normally,
// post-await code must run, and the signal must stay silent.
import { DurableObject } from "cloudflare:workers";
let log = [];
export class Probe extends DurableObject {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/started") return Response.json({ started: log.includes("do-start") });
    if (url.pathname === "/timer") {
      log.push("do-start");
      request.signal.addEventListener("abort", () => log.push("do-signal"));
      try {
        await new Promise((r) => setTimeout(r, 5000));
        log.push("do-timer-resolved");
      } catch (e) { log.push("do-timer-rejected: " + (e && e.message ? e.message : String(e))); }
      log.push("do-after aborted=" + request.signal.aborted);
      return new Response("do-done");
    }
    return new Response("not found", { status: 404 });
  }
}
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/events") return Response.json(log);
    if (url.pathname === "/reset") { log = []; return Response.json({ ok: true }); }
    return env.PROBE.get(env.PROBE.idFromName("one")).fetch(request);
  },
};
