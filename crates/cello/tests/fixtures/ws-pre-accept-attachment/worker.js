export default {
  fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/health") {
      return new Response("ok");
    }
    return env.ROOM.get(env.ROOM.idFromName("room")).fetch(request);
  },
};

export class Room {
  constructor(state) {
    this.state = state;
  }

  fetch(request) {
    const mode = new URL(request.url).pathname.slice(1);
    const [client, server] = Object.values(new WebSocketPair());
    if (mode === "before") {
      server.serializeAttachment({ order: "before" });
      this.state.acceptWebSocket(server);
    } else if (mode === "after") {
      this.state.acceptWebSocket(server);
      server.serializeAttachment({ order: "after" });
    } else if (mode === "mutated") {
      const obj = { order: "snapshot" };
      server.serializeAttachment(obj);
      obj.order = "mutated";
      this.state.acceptWebSocket(server);
    } else if (mode === "overwrite") {
      server.serializeAttachment({ step: 1 });
      server.serializeAttachment({ step: 2 });
      this.state.acceptWebSocket(server);
    } else if (mode === "null") {
      server.serializeAttachment(null);
      this.state.acceptWebSocket(server);
    } else if (mode === "date") {
      server.serializeAttachment(new Date(1700000000000));
      this.state.acceptWebSocket(server);
    } else if (mode === "before-then-after") {
      server.serializeAttachment({ phase: "before" });
      this.state.acceptWebSocket(server);
      server.serializeAttachment({ phase: "after" });
    } else {
      return new Response("unknown mode", { status: 404 });
    }
    return new Response(null, { status: 101, webSocket: client });
  }

  webSocketMessage(ws) {
    const att = ws.deserializeAttachment();
    if (att instanceof Date) {
      ws.send(JSON.stringify({ kind: "date", ms: att.getTime() }));
    } else {
      ws.send(JSON.stringify({ kind: typeof att, value: att === undefined ? "__undefined__" : att }));
    }
  }
}
