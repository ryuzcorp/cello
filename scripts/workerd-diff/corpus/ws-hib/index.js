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
    if (pathname !== "/ws")
      return new Response("not found", { status: 404 });
    const pair = new WebSocketPair();
    this.state.acceptWebSocket(pair[1], ["probe"]);
    return new Response(null, { status: 101, webSocket: pair[0] });
  }
  async webSocketMessage(ws, message) {
    const reply = JSON.stringify({
      binaryType: ws.binaryType,
      tag: Object.prototype.toString.call(message),
      isBlob: message instanceof Blob,
      isBuffer: message instanceof ArrayBuffer,
      byteLength: message?.byteLength ?? null,
      text: typeof message === "string" ? message : null,
      bytes: message instanceof ArrayBuffer ? [...new Uint8Array(message)] : null,
    });
    // The broadcast shape real code uses: every socket `getWebSockets()`
    // hands out is accepted, so sending on it must not throw.
    for (const peer of this.state.getWebSockets()) peer.send(reply);
  }
}

export default {
  async fetch(request, env) {
    return env.HIB.getByName("hibernator").fetch(request);
  },
};
