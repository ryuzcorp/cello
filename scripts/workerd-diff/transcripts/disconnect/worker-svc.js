// Callee for the service-abort ground-truth case: records whether its own
// incoming abort signal fires when the caller aborts, and whether it runs
// to completion anyway. /log and /reset let the caller sample the record
// with a second, un-aborted call.
let log = [];
export default {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/log") return Response.json(log);
    if (url.pathname === "/reset") {
      log = [];
      return Response.json({ ok: true });
    }
    const at = Date.now();
    log.push(["svc-start", 0]);
    request.signal.addEventListener("abort", () => {
      log.push(["svc-signal", Date.now() - at]);
    });
    await new Promise((r) => setTimeout(r, 2000));
    log.push(["svc-after", Date.now() - at, request.signal.aborted]);
    return new Response("svc-body");
  },
};
