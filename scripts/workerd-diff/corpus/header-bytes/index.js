// Issue #295: request headers carrying raw non-ASCII bytes. The Worker
// reports what it sees via `request.headers.get` as code-point hex lists,
// so the transcript body stays ASCII whatever bytes the wire carried.
const codes = (value) =>
  value === null
    ? "MISSING"
    : [...value].map((c) => c.codePointAt(0).toString(16)).join(",");

export default {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/headers") {
      return new Response(
        JSON.stringify({
          cookie: codes(request.headers.get("cookie")),
          broken: codes(request.headers.get("x-broken")),
          invalid: codes(request.headers.get("x-invalid")),
        }),
        { headers: { "content-type": "application/json" } },
      );
    }
    return new Response("not found", { status: 404 });
  },
};
