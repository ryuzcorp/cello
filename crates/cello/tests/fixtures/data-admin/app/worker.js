export default {
  async fetch(req) {
    const path = new URL(req.url).pathname;
    // The harness polls `/health` for readiness: it must answer 200 once
    // the app is loaded, exactly like the gate fixture's `health` route.
    if (path === "/health") {
      return Response.json({ ok: true });
    }
    // Unknown paths refuse with a marker: the admin tests assert the
    // public listener forwards `/_cello/admin/v1/...` here (the worker's
    // marker) instead of serving the admin surface.
    if (path !== "/") {
      return Response.json({ error: "worker", path }, { status: 404 });
    }
    return new Response("ok");
  },
};
