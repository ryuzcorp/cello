// Modified by Ryuz Corp (Cello): server-initiated close fixture (upstream #279).
// Apache-2.0.
const events = new Map();
const sockets = new Map();
const record = (name, event) => {
  const list = events.get(name);
  if (list) list.push(event);
};
const open = (name, setup) => {
  const [client, server] = Object.values(new WebSocketPair());
  server.accept();
  events.set(name, []);
  sockets.set(name, server);
  server.addEventListener("close", (event) => record(name, {
    event: "close",
    code: event.code,
    reason: event.reason,
    wasClean: event.wasClean,
  }));
  server.addEventListener("error", (event) => record(name, {
    event: "error",
    message: String(event.message ?? event.error?.message ?? ""),
  }));
  setup?.(server);
  return new Response(null, { status: 101, webSocket: client });
};

export default {
  async fetch(req) {
    const url = new URL(req.url);
    if (url.pathname === "/health") return new Response("ok");
    if (url.pathname === "/events") {
      const name = url.searchParams.get("name") || "";
      return Response.json(events.get(name) || []);
    }
    if (url.pathname === "/state") {
      const name = url.searchParams.get("name") || "";
      return Response.json({ state: sockets.get(name)?.readyState ?? null });
    }
    if (url.pathname === "/local-close") {
      const name = url.searchParams.get("name") || "local";
      return open(name, (server) => {
        server.addEventListener("message", () => server.close(4001, "local"));
      });
    }
    if (url.pathname === "/peer-drop") {
      const name = url.searchParams.get("name") || "drop";
      return open(name);
    }
    if (url.pathname === "/manual") {
      const name = url.searchParams.get("name") || "manual";
      const mode = url.searchParams.get("mode") || "reply";
      return open(name, (server) => {
        server.addEventListener("close", (event) => {
          record(name, {
            event: "close",
            code: event.code,
            reason: event.reason,
            wasClean: event.wasClean,
          });
          if (mode === "reply") server.close(4003, "custom");
        });
      });
    }
    if (url.pathname === "/validate") {
      const code = Number(url.searchParams.get("code"));
      const pair = new WebSocketPair();
      const server = pair[1];
      server.accept();
      try {
        server.close(code, "x");
        return Response.json({ threw: null });
      } catch (e) {
        return Response.json({ threw: e.name + ": " + e.message });
      }
    }
    if (url.pathname === "/big-echo") {
      // Echo one message of any size back: a single 16-32 MiB message must
      // pass an idle tenant pump intact instead of ending the socket loudly
      // with 1011. binaryType is opt-in since the standard default (a Blob)
      // took effect; sending a Blob would stringify it, as workerd does.
      const [client, server] = Object.values(new WebSocketPair());
      server.accept();
      server.binaryType = "arraybuffer";
      server.addEventListener("message", (e) => server.send(e.data));
      return new Response(null, { status: 101, webSocket: client });
    }
    const [client, server] = Object.values(new WebSocketPair());
    server.accept();
    server.addEventListener("message", () => server.close(1008, "refused"));
    return new Response(null, { status: 101, webSocket: client });
  },
};
