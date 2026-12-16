// A dial closed during CONNECTING inside a Durable Object, against a live
// peer: the handshake would resolve after close(), but workerd cancels the
// dial and settles with error then close.
export class Dialer {
  constructor(state, env) {
    this.state = state;
    this.env = env;
  }
  async fetch() {
    const url = this.env.HELPER.replace(/^http:/, "ws:") + "/ws-echo";
    const ws = new WebSocket(url);
    const events = [];
    const settled = new Promise((resolve) => {
      ws.addEventListener("open", () => events.push({ type: "open" }));
      ws.addEventListener("error", (event) => events.push({
        type: "error",
        readyState: ws.readyState,
        message: String(event.message ?? ""),
        error: event.error === undefined
          ? null
          : String(event.error?.message ?? event.error),
        errorName: event.error?.name ?? null,
        isError: event.error instanceof Error,
      }));
      ws.addEventListener("close", (event) => {
        events.push({
          type: "close",
          readyState: ws.readyState,
          code: event.code,
          reason: event.reason,
          wasClean: event.wasClean,
        });
        resolve();
      });
      setTimeout(resolve, 1500);
    });
    const before = ws.readyState;
    ws.close(1001, "x");
    const afterClose = ws.readyState;
    let secondClose;
    try {
      ws.close(1001, "x");
      secondClose = { ok: true, value: ws.readyState };
    } catch (error) {
      secondClose = {
        ok: false,
        name: error?.name ?? String(error),
        message: String(error?.message ?? error),
      };
    }
    await settled;
    return Response.json({
      before,
      afterClose,
      secondClose,
      events,
      final: ws.readyState,
      bufferedAmount: ws.bufferedAmount,
    });
  }
}

export default {
  async fetch(request, env) {
    if (new URL(request.url).pathname !== "/released-close") {
      return new Response("not found", { status: 404 });
    }
    return env.DIALER.getByName("d1").fetch(request);
  },
};
