// Modified by Ryuz Corp (Cello): server-initiated close fixture (upstream #279).
// Apache-2.0.
import { DurableObject } from "cloudflare:workers";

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

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export class Sock extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.logs = new Map();
    this.sockets = new Map();
    this.floodSocket = null;
  }
  async webSocketMessage(ws, message) {
    if (ws === this.floodSocket) {
      await new Promise(() => {});
    }
  }
  async webSocketClose(ws, code, reason, wasClean) {
    let name = "hib";
    try {
      const tags = this.ctx.getTags(ws);
      if (tags && tags.length) name = tags[0];
    } catch {}
    this.log(name, {
      event: "close",
      code,
      reason,
      wasClean,
      state: ws.readyState,
    });
  }
  log(name, row) {
    let list = this.logs.get(name);
    if (!list) {
      list = [];
      this.logs.set(name, list);
    }
    list.push(row);
  }
  async fetch(req) {
    const url = new URL(req.url);
    const path = url.pathname;
    if (path === "/sock/log") {
      return Response.json(this.logs.get(url.searchParams.get("name") || "") || []);
    }
    if (path === "/sock/scope") {
      return Response.json({ scope: "Sock:" + this.ctx.id.toString() });
    }
    if (path === "/sock/hib") {
      const name = url.searchParams.get("name") || "hib";
      if (!this.logs.has(name)) this.logs.set(name, []);
      const [client, server] = Object.values(new WebSocketPair());
      this.sockets.set(name, server);
      this.ctx.acceptWebSocket(server, [name]);
      return new Response(null, { status: 101, webSocket: client });
    }
    if (path === "/sock/close-delay") {
      const name = url.searchParams.get("name") || "delay";
      this.logs.set(name, []);
      const [client, server] = Object.values(new WebSocketPair());
      this.sockets.set(name, server);
      server.accept();
      server.addEventListener("close", (event) => {
        this.log(name, {
          event: "close",
          code: event.code,
          reason: event.reason,
          wasClean: event.wasClean,
          state: server.readyState,
        });
        (async () => {
          await sleep(600);
          try {
            server.close(1003, "after");
            this.log(name, { event: "close-called", state: server.readyState });
          } catch (error) {
            this.log(name, { event: "close-error", message: String(error?.message ?? error) });
          }
        })();
      });
      return new Response(null, { status: 101, webSocket: client });
    }
    if (path === "/sock/dial-many") {
      const name = url.searchParams.get("name") || "dial-many";
      const target = url.searchParams.get("target");
      const n = Number(url.searchParams.get("n") || "20");
      this.logs.set(name, []);
      const list = [];
      for (let i = 0; i < n; i++) {
        const response = await fetch(target, { headers: { Upgrade: "websocket" } });
        const ws = response.webSocket;
        ws.accept({ allowHalfOpen: true });
        ws.addEventListener("close", (event) => {
          this.log(name, {
            event: "close",
            index: i,
            code: event.code,
            reason: event.reason,
            wasClean: event.wasClean,
          });
        });
        list.push(ws);
        ws.send("ready");
      }
      this.sockets.set(name, list);
      return Response.json({ accepted: n });
    }
    if (path === "/sock/hold") {
      const name = url.searchParams.get("name") || "hold";
      this.logs.set(name, []);
      const [client, server] = Object.values(new WebSocketPair());
      this.sockets.set(name, server);
      server.accept();
      server.addEventListener("close", (event) => {
        this.log(name, {
          event: "close",
          code: event.code,
          reason: event.reason,
          wasClean: event.wasClean,
          state: server.readyState,
        });
      });
      return new Response(null, { status: 101, webSocket: client });
    }
    if (path === "/sock/drop-state") {
      const name = url.searchParams.get("name") || "drop";
      const local = url.searchParams.get("local") === "1";
      this.logs.set(name, []);
      const [client, server] = Object.values(new WebSocketPair());
      this.sockets.set(name, server);
      server.accept();
      if (local) {
        server.addEventListener("message", () => server.close(1000, "local"));
      }
      server.addEventListener("close", (event) => {
        this.log(name, {
          event: "close",
          code: event.code,
          reason: event.reason,
          wasClean: event.wasClean,
          state: server.readyState,
        });
      });
      return new Response(null, { status: 101, webSocket: client });
    }
    if (path === "/sock/flood") {
      const pair = new WebSocketPair();
      const [client, server] = Object.values(pair);
      this.floodSocket = server;
      this.ctx.acceptWebSocket(server, ["flood"]);
      client.accept();
      const body = "x".repeat(1024 * 1024);
      for (let i = 0; i < 1024; i++) client.send(body);
      await new Promise((resolve) => setTimeout(resolve, 0));
      return Response.json({ sent: 1024 });
    }
    if (path === "/sock/dial") {
      const name = url.searchParams.get("name") || "dial";
      const mode = url.searchParams.get("mode") || "new";
      const target = url.searchParams.get("target");
      this.logs.set(name, []);
      let ws;
      try {
        if (mode === "new") {
          ws = new WebSocket(target);
          await Promise.race([
            new Promise((resolve) => ws.addEventListener("open", resolve, { once: true })),
            sleep(1000),
          ]);
        } else {
          const response = await fetch(target, { headers: { Upgrade: "websocket" } });
          ws = response.webSocket;
          ws.accept({ allowHalfOpen: true });
        }
      } catch (error) {
        this.log(name, { event: "dial-error", message: String(error?.message ?? error) });
        return Response.json({ error: String(error?.message ?? error) });
      }
      this.sockets.set(name, ws);
      let closed;
      const done = new Promise((resolve) => { closed = resolve; });
      ws.addEventListener("error", (event) => {
        this.log(name, { event: "error", message: String(event.message ?? event.error?.message ?? "") });
      });
      ws.addEventListener("close", (event) => {
        this.log(name, {
          event: "close",
          code: event.code,
          reason: event.reason,
          wasClean: event.wasClean,
          state: ws.readyState,
        });
        closed();
      });
      ws.send("ready");
      await Promise.race([done, sleep(1000)]);
      await sleep(250);
      return Response.json({ mode, state: ws.readyState });
    }
    return new Response("not found", { status: 404 });
  }
}

export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    if (url.pathname.startsWith("/sock/")) {
      return env.SOCK.getByName(url.searchParams.get("name") || "a").fetch(req);
    }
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
    if (url.pathname === "/ws-diagnostics") {
      if (typeof globalThis.__celloWsRegistryForTestOnly !== "function") {
        return new Response("diagnostics unavailable", { status: 503 });
      }
      return Response.json(globalThis.__celloWsRegistryForTestOnly());
    }
    if (url.pathname === "/failed-dials") {
      const n = Number(url.searchParams.get("n") || "32");
      for (let i = 0; i < n; i++) {
        const ws = new WebSocket("ws://127.0.0.1:1/");
        ws.addEventListener("error", () => {});
        ws.addEventListener("close", () => {});
      }
      return Response.json({ created: n });
    }
    if (url.pathname === "/worker-dial-close-timer") {
      const name = url.searchParams.get("name") || "dial-timer";
      const target = url.searchParams.get("target");
      const delay = Number(url.searchParams.get("delay") || "700");
      events.set(name, []);
      try {
        const response = await fetch(target, { headers: { Upgrade: "websocket" } });
        const ws = response.webSocket;
        ws.accept({ allowHalfOpen: true });
        ws.addEventListener("close", (event) => {
          record(name, {
            event: "close",
            code: event.code,
            reason: event.reason,
            wasClean: event.wasClean,
            state: ws.readyState,
          });
          setTimeout(() => {
            record(name, { event: "timer-fired" });
            try {
              ws.close(1003, "late");
              record(name, { event: "close-called" });
            } catch (error) {
              record(name, { event: "close-error", message: String(error?.message ?? error) });
            }
          }, delay);
        });
        return Response.json({ accepted: true });
      } catch (error) {
        return Response.json({ error: String(error?.message ?? error) });
      }
    }
    if (url.pathname === "/worker-preaccept-auto") {
      const name = url.searchParams.get("name") || "preaccept";
      const target = url.searchParams.get("target");
      const half = url.searchParams.get("half") || "default";
      events.set(name, []);
      try {
        const response = await fetch(target, { headers: { Upgrade: "websocket" } });
        const ws = response.webSocket;
        await sleep(150);
        if (half === "false") ws.accept({ allowHalfOpen: false });
        else ws.accept();
        ws.addEventListener("close", (event) => {
          record(name, {
            event: "close",
            code: event.code,
            reason: event.reason,
            wasClean: event.wasClean,
            state: ws.readyState,
          });
        });
        return Response.json({ accepted: true });
      } catch (error) {
        return Response.json({ error: String(error?.message ?? error) });
      }
    }
    if (url.pathname === "/worker-reset-close") {
      const name = url.searchParams.get("name") || "worker-reset";
      return open(name, (server) => {
        server.addEventListener("close", () => {
          (async () => {
            await sleep(600);
            record(name, { event: "timer-fired" });
            try {
              server.close(1003, "late");
              record(name, { event: "close-called", state: server.readyState });
            } catch (error) {
              record(name, { event: "close-error", message: String(error?.message ?? error) });
            }
          })();
        });
      });
    }
    if (url.pathname === "/worker-preaccept-empty") {
      const name = url.searchParams.get("name") || "empty-preaccept";
      const target = url.searchParams.get("target");
      events.set(name, []);
      try {
        const response = await fetch(target, { headers: { Upgrade: "websocket" } });
        const ws = response.webSocket;
        ws.addEventListener("close", (event) => {
          record(name, {
            event: "close",
            code: event.code,
            reason: event.reason,
            wasClean: event.wasClean,
            state: ws.readyState,
          });
        });
        await sleep(150);
        ws.accept();
        return Response.json({ accepted: true });
      } catch (error) {
        return Response.json({ error: String(error?.message ?? error) });
      }
    }
    if (url.pathname === "/worker-manual-close") {
      const name = url.searchParams.get("name") || "worker-delay";
      return open(name, (server) => {
        server.addEventListener("close", (event) => {
          record(name, {
            event: "close",
            code: event.code,
            reason: event.reason,
            wasClean: event.wasClean,
            state: server.readyState,
          });
          (async () => {
            await sleep(600);
            try {
              server.close(1003, "delayed-reply");
              record(name, { event: "close-called", state: server.readyState });
            } catch (error) {
              record(name, { event: "close-error", message: String(error?.message ?? error) });
            }
          })();
        });
      });
    }
    if (url.pathname === "/worker-dial") {
      const name = url.searchParams.get("name") || "worker-dial";
      const target = url.searchParams.get("target");
      events.set(name, []);
      try {
        const response = await fetch(target, { headers: { Upgrade: "websocket" } });
        const ws = response.webSocket;
        ws.accept({ allowHalfOpen: true });
        ws.addEventListener("close", (event) => {
          record(name, {
            event: "close",
            code: event.code,
            reason: event.reason,
            wasClean: event.wasClean,
            state: ws.readyState,
          });
          ws.close(1003, "custom");
          record(name, { event: "close-called", state: ws.readyState });
        });
        return Response.json({ accepted: true });
      } catch (error) {
        return Response.json({ error: String(error?.message ?? error) });
      }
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
