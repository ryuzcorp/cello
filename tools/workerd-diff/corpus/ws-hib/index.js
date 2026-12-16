// A hibernatable Durable Object WebSocket: the binary message type workerd
// passes to webSocketMessage() is independent of binaryType, and the socket
// reports the standard default.
const errorInfo = (error) => ({
  ctor: error?.constructor?.name ?? typeof error,
  name: error?.name ?? String(error),
  message: String(error?.message ?? error),
  isDom: error instanceof DOMException,
});

export class Hib {
  constructor(state) {
    this.state = state;
    this.events = [];
    this.replyClose = false;
    this.releaseWait = null;
    this.bigTest = false;
  }
  async fetch(request) {
    const pathname = new URL(request.url).pathname;
    if (pathname === "/ws-pair-close-peer") {
      // #400 review: acceptWebSocket() accepts only the socket it was handed.
      // The pair's other end stays unaccepted: close() and send() refuse with
      // the accept TypeError and leave readyState OPEN.
      const pair = new WebSocketPair();
      this.state.acceptWebSocket(pair[1], ["probe"]);
      const attemptClose = (socket, ...args) => {
        try {
          socket.close(...args);
          return { ok: true, readyState: socket.readyState };
        } catch (error) {
          return {
            ok: false,
            ...errorInfo(error),
            readyState: socket.readyState,
          };
        }
      };
      const attemptSend = (socket, data) => {
        try {
          socket.send(data);
          return { ok: true, readyState: socket.readyState };
        } catch (error) {
          return {
            ok: false,
            ...errorInfo(error),
            readyState: socket.readyState,
          };
        }
      };
      const attemptGetTags = (socket) => {
        try {
          return { ok: true, value: this.state.getTags(socket) };
        } catch (error) {
          return { ok: false, ...errorInfo(error) };
        }
      };
      const regular = new WebSocketPair();
      regular[0].accept();
      return Response.json({
        before: pair[0].readyState,
        close: attemptClose(pair[0]),
        closeReason: attemptClose(pair[0], 1000, "bye"),
        closeFractional: attemptClose(pair[0], 1000.5),
        closeInvalid: attemptClose(pair[0], 999.9),
        after: pair[0].readyState,
        send: attemptSend(pair[0], "x"),
        getTagsUnaccepted: attemptGetTags(pair[0]),
        getTagsHibernatable: attemptGetTags(pair[1]),
        getTagsRegular: attemptGetTags(regular[0]),
        getTagsNotSocket: attemptGetTags({}),
      });
    }
    if (pathname === "/accept-pair-errors") {
      const attempt = (fn) => {
        try {
          const value = fn();
          return { ok: true, value };
        } catch (error) {
          return { ok: false, ...errorInfo(error) };
        }
      };
      const pair = new WebSocketPair();
      pair[0].accept();
      const peerAccepted = attempt(() => this.state.acceptWebSocket(pair[1]));
      const alreadyAccepted = attempt(() => this.state.acceptWebSocket(pair[0]));
      const fresh = new WebSocketPair();
      const accepted = attempt(() => this.state.acceptWebSocket(fresh[0], ["fresh"]));
      const tags = attempt(() => this.state.getTags(fresh[0]));
      const peerAfter = attempt(() => this.state.acceptWebSocket(fresh[1]));
      return Response.json({
        peerAccepted,
        alreadyAccepted,
        accepted,
        tags,
        peerAfter,
        listed: this.state.getWebSockets().length,
      });
    }
    if (pathname === "/pair-order") {
      this.events = [];
      this.releaseWait = null;
      const pair = new WebSocketPair();
      const [client, server] = Object.values(pair);
      this.state.acceptWebSocket(server, ["order"]);
      client.accept();
      this.pair = pair;
      client.send("wait");
      client.send("release");
      client.send("after");
      client.close(1000, "order-done");
      const deadline = Date.now() + 1000;
      while (Date.now() < deadline && this.events.length < 5) {
        await new Promise((resolve) => setTimeout(resolve, 10));
      }
      return Response.json({
        events: this.events,
        states: [client.readyState, server.readyState],
        listedAfter: this.state.getWebSockets().length,
      });
    }
    if (pathname === "/pair-big") {
      this.events = [];
      this.bigTest = true;
      const pair = new WebSocketPair();
      const [client, server] = Object.values(pair);
      this.state.acceptWebSocket(server, ["big"]);
      client.accept();
      this.pair = pair;
      const BIG = 1024 * 1024;
      const body = "x".repeat(BIG);
      for (let i = 0; i < 34; i++) client.send(body);
      client.send("marker");
      const deadline = Date.now() + 5000;
      while (Date.now() < deadline && this.events.length < 35) {
        await new Promise((resolve) => setTimeout(resolve, 10));
      }
      this.bigTest = false;
      return Response.json({
        count: this.events.length,
        marker: this.events.some((event) => event.text === "marker"),
        last: this.events[this.events.length - 1]?.text ?? null,
        states: [client.readyState, server.readyState],
      });
    }
    if (pathname === "/pair-auto-times") {
      this.events = [];
      const pair = new WebSocketPair();
      const [client, server] = Object.values(pair);
      this.state.setWebSocketAutoResponse(
        new WebSocketRequestResponsePair("ping", "pong"),
      );
      this.state.acceptWebSocket(server, ["auto-times"]);
      client.accept();
      this.pair = pair;
      let pongs = 0;
      client.addEventListener("message", (event) => {
        if (event.data === "pong") pongs++;
      });
      const stamps = [];
      for (let i = 0; i < 3; i++) {
        await new Promise((resolve) => setTimeout(resolve, 5));
        client.send("ping");
        const deadline = Date.now() + 1000;
        while (Date.now() < deadline && pongs <= i) {
          await new Promise((resolve) => setTimeout(resolve, 1));
        }
        const stamp = this.state.getWebSocketAutoResponseTimestamp(server);
        stamps.push(stamp instanceof Date ? stamp.getTime() : null);
      }
      return Response.json({
        count: stamps.length,
        nonNull: stamps.every((value) => value !== null),
        distinct: new Set(stamps).size,
        increasing: stamps[0] <= stamps[1] && stamps[1] <= stamps[2],
      });
    }
    if (pathname === "/pair-delivery") {
      this.events = [];
      const pair = new WebSocketPair();
      const [client, server] = Object.values(pair);
      this.state.acceptWebSocket(server, ["probe", "extra"]);
      client.accept();
      this.pair = pair;
      const listed = this.state.getWebSockets().map((ws) => ({
        same: ws === server,
        tags: this.state.getTags(ws),
        tagProbe: this.state.getWebSockets("probe").length,
        tagExtra: this.state.getWebSockets("extra").length,
        tagMissing: this.state.getWebSockets("missing").length,
      }));
      const clientSeen = [];
      client.addEventListener("message", (event) => {
        const data = event.data;
        clientSeen.push(typeof data === "string" ? data : [...new Uint8Array(data)]);
      });
      server.serializeAttachment({ marker: "attached", count: 1 });
      const attachment = server.deserializeAttachment();
      const attachmentListed =
        this.state.getWebSockets().find((ws) => ws === server)?.deserializeAttachment();
      client.send("hello");
      client.send(new Uint8Array([1, 2, 3]).buffer);
      client.close(1000, "done");
      const deadline = Date.now() + 1000;
      while (Date.now() < deadline && this.events.length < 3) {
        await new Promise((resolve) => setTimeout(resolve, 10));
      }
      const tagsAfter = (() => {
        try {
          return this.state.getTags(server);
        } catch (error) {
          return { error: String(error?.message ?? error) };
        }
      })();
      return Response.json({
        listed,
        attachment,
        attachmentListed,
        events: this.events,
        clientSeen,
        finalStates: [client.readyState, server.readyState],
        listedAfter: this.state.getWebSockets().length,
        tagsAfter,
      });
    }
    if (pathname === "/pair-auto") {
      this.events = [];
      const pair = new WebSocketPair();
      const [client, server] = Object.values(pair);
      this.state.setWebSocketAutoResponse(
        new WebSocketRequestResponsePair("ping", "pong"),
      );
      this.state.acceptWebSocket(server, ["probe"]);
      client.accept();
      this.pair = pair;
      const clientSeen = [];
      client.addEventListener("message", (event) => clientSeen.push(event.data));
      client.send("ping");
      client.send("hello");
      const deadline = Date.now() + 1000;
      while (Date.now() < deadline && this.events.length < 1) {
        await new Promise((resolve) => setTimeout(resolve, 10));
      }
      await new Promise((resolve) => setTimeout(resolve, 20));
      const stamp = this.state.getWebSocketAutoResponseTimestamp(server);
      return Response.json({
        clientSeen,
        events: this.events,
        stampIsDate: stamp instanceof Date,
        stampKind: stamp === null ? "null" : "date",
      });
    }
    if (pathname === "/pair-server-close") {
      this.events = [];
      this.replyClose = false;
      const pair = new WebSocketPair();
      const [client, server] = Object.values(pair);
      this.state.acceptWebSocket(server, ["probe"]);
      client.accept();
      this.pair = pair;
      const clientEvents = [];
      const clientClosed = new Promise((resolve) => {
        client.addEventListener("close", (event) => {
          clientEvents.push({
            state: client.readyState,
            code: event.code,
            reason: event.reason,
            wasClean: event.wasClean,
          });
          resolve();
        });
      });
      const before = server.readyState;
      server.close(1000, "srv");
      const afterClose = server.readyState;
      let send = null;
      try {
        server.send("x");
        send = { ok: true };
      } catch (error) {
        send = { ok: false, ...errorInfo(error) };
      }
      let secondClose = null;
      try {
        server.close(1000, "again");
        secondClose = { ok: true, value: server.readyState };
      } catch (error) {
        secondClose = { ok: false, ...errorInfo(error) };
      }
      const deadline = Date.now() + 1000;
      while (Date.now() < deadline && this.events.length < 1) {
        await new Promise((resolve) => setTimeout(resolve, 10));
      }
      await Promise.race([
        clientClosed,
        new Promise((resolve) => setTimeout(resolve, 1000)),
      ]);
      return Response.json({
        before,
        afterClose,
        send,
        secondClose,
        events: this.events,
        clientEvents,
        finalStates: [client.readyState, server.readyState],
        listedAfter: this.state.getWebSockets().length,
      });
    }
    if (pathname === "/pair-fire") {
      this.events = [];
      const pair = new WebSocketPair();
      const [client, server] = Object.values(pair);
      this.state.acceptWebSocket(server, ["fire"]);
      client.accept();
      this.pair = pair;
      client.send("fire-msg");
      client.send(new Uint8Array([9, 8]).buffer);
      client.close(1000, "fire-done");
      return Response.json({ sent: true });
    }
    if (pathname === "/pair-fire-log") {
      const deadline = Date.now() + 1000;
      while (Date.now() < deadline && this.events.length < 3) {
        await new Promise((resolve) => setTimeout(resolve, 10));
      }
      return Response.json({
        events: this.events,
        states: [this.pair[0].readyState, this.pair[1].readyState],
      });
    }
    if (pathname === "/pair-close-reply") {
      this.events = [];
      this.replyClose = true;
      const pair = new WebSocketPair();
      const [client, server] = Object.values(pair);
      this.state.acceptWebSocket(server, ["probe"]);
      client.accept();
      this.pair = pair;
      const clientEvents = [];
      const clientClosed = new Promise((resolve) => {
        client.addEventListener("close", (event) => {
          clientEvents.push({
            state: client.readyState,
            code: event.code,
            reason: event.reason,
            wasClean: event.wasClean,
          });
          resolve();
        });
      });
      client.close(1000, "client-done");
      const deadline = Date.now() + 1000;
      while (Date.now() < deadline && this.events.length < 1) {
        await new Promise((resolve) => setTimeout(resolve, 10));
      }
      await Promise.race([
        clientClosed,
        new Promise((resolve) => setTimeout(resolve, 1000)),
      ]);
      const tagsAfter = (() => {
        try {
          return this.state.getTags(server);
        } catch (error) {
          return { error: String(error?.message ?? error) };
        }
      })();
      return Response.json({
        events: this.events,
        clientEvents,
        finalStates: [client.readyState, server.readyState],
        listedAfter: this.state.getWebSockets().length,
        tagsAfter,
      });
    }
    if (pathname === "/pair-throw") {
      this.events = [];
      const pair = new WebSocketPair();
      const [client, server] = Object.values(pair);
      this.state.acceptWebSocket(server, ["probe"]);
      client.accept();
      this.pair = pair;
      const clientSeen = [];
      client.addEventListener("message", (event) => clientSeen.push(event.data));
      client.addEventListener("error", (event) => clientSeen.push(
        `error:${String(event.error?.message ?? event.message ?? "")}`));
      client.addEventListener("close", (event) => clientSeen.push(
        `close:${event.code}:${event.reason}:${event.wasClean}`));
      client.send("boom");
      client.send("after");
      const deadline = Date.now() + 1000;
      while (Date.now() < deadline && this.events.length < 2) {
        await new Promise((resolve) => setTimeout(resolve, 10));
      }
      await new Promise((resolve) => setTimeout(resolve, 30));
      return Response.json({
        events: this.events,
        clientSeen,
        final: [client.readyState, server.readyState],
      });
    }
    if (pathname !== "/ws")
      return new Response("not found", { status: 404 });
    const pair = new WebSocketPair();
    this.state.acceptWebSocket(pair[1], ["probe"]);
    return new Response(null, { status: 101, webSocket: pair[0] });
  }
  async webSocketMessage(ws, message) {
    if (message === "boom") {
      this.events.push({ kind: "attempt", text: message });
      throw new Error("handler failed");
    }
    if (message === "wait") {
      this.events.push({ kind: "wait-start", state: ws.readyState });
      await new Promise((resolve) => { this.releaseWait = resolve; });
      this.events.push({ kind: "wait-resumed", state: ws.readyState });
      return;
    }
    if (this.bigTest) {
      this.events.push({
        kind: "message",
        text: typeof message === "string" && message.length > 1024
          ? `big:${message.length}` : message,
      });
      return;
    }
    if (message === "release") {
      this.events.push({ kind: "release", state: ws.readyState });
      if (this.releaseWait !== null) {
        const release = this.releaseWait;
        this.releaseWait = null;
        release();
      }
      return;
    }
    const reply = JSON.stringify({
      binaryType: ws.binaryType,
      tag: Object.prototype.toString.call(message),
      isBlob: message instanceof Blob,
      isBuffer: message instanceof ArrayBuffer,
      byteLength: message?.byteLength ?? null,
      text: typeof message === "string" ? message : null,
      bytes: message instanceof ArrayBuffer ? [...new Uint8Array(message)] : null,
    });
    if (this.events.length >= 0) {
      this.events.push({
        kind: "message",
        text: typeof message === "string" ? message : null,
        bytes: message instanceof ArrayBuffer ? [...new Uint8Array(message)] : null,
        state: ws.readyState,
      });
    }
    // The broadcast shape real code uses: every socket `getWebSockets()`
    // hands out is accepted, so sending on it must not throw.
    for (const peer of this.state.getWebSockets()) peer.send(reply);
  }
  async webSocketClose(ws, code, reason, wasClean) {
    const row = {
      kind: "close",
      code,
      reason,
      wasClean,
      state: ws.readyState,
      tags: this.state.getTags(ws),
    };
    if (this.replyClose) {
      ws.close(1000, "hib-reply");
      row.afterClose = ws.readyState;
    }
    this.events.push(row);
  }
  async webSocketError(ws, error) {
    this.events.push({
      kind: "error",
      message: String(error?.message ?? error),
      name: error?.name ?? null,
      isError: error instanceof Error,
      state: ws.readyState,
    });
  }
}

export default {
  async fetch(request, env) {
    const pathname = new URL(request.url).pathname;
    // Each pair probe gets its own object, so sockets accepted by an earlier
    // case never leak into a later case's getWebSockets() listing.
      const name = pathname === "/pair-big"
        ? "pair-big"
        : pathname === "/pair-auto-times"
          ? "pair-auto-times"
          : pathname === "/pair-delivery"
      ? "pair-delivery"
      : pathname === "/accept-pair-errors"
        ? "accept-pair-errors"
        : pathname === "/pair-order"
          ? "pair-order"
      : pathname === "/pair-auto"
        ? "pair-auto"
        : pathname === "/pair-throw"
          ? "pair-throw"
          : pathname === "/pair-close-reply"
            ? "pair-close-reply"
            : pathname === "/pair-server-close"
              ? "pair-server-close"
              : pathname === "/pair-fire" || pathname === "/pair-fire-log"
                ? "pair-fire"
                : "hibernator";
    return env.HIB.getByName(name).fetch(request);
  },
};
