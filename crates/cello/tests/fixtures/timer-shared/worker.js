// Timer-shared-across-requests fixture (ryuzcorp/cello#322, upstream
// denoland/celld#294). A 500 ms timer promise created by request A is
// awaited by both A and a later request B. Workerd holds a bare sleep to
// its deadline no matter who hangs up: A's disconnect must not resolve
// the shared promise early, and both handlers must observe the deadline.
let shared = null;
let t0 = 0;
let started = false;
let aElapsed = null;
let bElapsed = null;

export default {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/state") {
      return Response.json({ started, t0, aElapsed, bElapsed });
    }
    if (url.pathname === "/reset") {
      shared = null;
      t0 = 0;
      started = false;
      aElapsed = null;
      bElapsed = null;
      return Response.json({ ok: true });
    }
    if (url.pathname === "/start") {
      t0 = Date.now();
      started = true;
      shared = new Promise((resolve) => {
        setTimeout(() => resolve(Date.now() - t0), 500);
      });
      aElapsed = await shared;
      return Response.json({ who: "a", elapsed: aElapsed });
    }
    if (url.pathname === "/join") {
      if (shared === null) {
        return Response.json({ error: "no shared timer" }, { status: 409 });
      }
      bElapsed = await shared;
      return Response.json({ who: "b", elapsed: bElapsed });
    }
    return Response.json({ error: "not found" }, { status: 404 });
  },
};
