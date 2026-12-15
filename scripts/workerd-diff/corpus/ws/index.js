// A WebSocket that reports how each message arrived, switches binaryType
// after the first binary frame, and (on /pair) drives both ends of a pair
// inside the isolate so a client-side socket's binaryType is covered too.
const describe = (socket, data) => ({
  binaryType: socket.binaryType,
  tag: Object.prototype.toString.call(data),
  isBlob: data instanceof Blob,
  byteLength: data?.byteLength ?? data?.size ?? null,
  text: typeof data === "string" ? data : null,
  bytes: data instanceof ArrayBuffer ? [...new Uint8Array(data)] : null,
});

const settle = () => new Promise((resolve) => setTimeout(resolve, 5));

const errorInfo = (error) => ({
  ctor: error?.constructor?.name ?? typeof error,
  name: error?.name ?? String(error),
  message: String(error?.message ?? error),
  isDom: error instanceof DOMException,
});

// workerd serve redacts internal C++ exceptions in error events with an
// opaque reference, while Cello synthesizes the typed message workerd's
// source exposes. Normalize the redacted and typed forms to the same stable
// record; any other error text stays raw and fails the differential gate.
const describeDialError = (event, expected) => {
  const message = String(event.message ?? "");
  const error = event.error;
  const errorMessage = String(error?.message ?? error ?? "");
  const redacted = /^Uncaught Error: internal error; reference = \S+$/.test(message)
    && /^internal error; reference = \S+$/.test(errorMessage)
    && error?.name === "Error";
  if (expected === "network-lost") {
    const typed = error instanceof Error && !(error instanceof TypeError)
      && error.name === "Error"
      && errorMessage === "Network connection lost."
      && message === "Uncaught Error: Network connection lost.";
    if (redacted || typed) {
      return { type: "error", readyState: event.readyState, kind: "network-lost" };
    }
  } else {
    const expectedMessage =
      "Failed to establish the WebSocket connection: expected server to reply " +
      "with HTTP status code 101 (switching protocols), but received " +
      `${expected.status} instead.`;
    const typed = error instanceof TypeError
      && error.name === "TypeError"
      && errorMessage === expectedMessage
      && message === `Uncaught TypeError: ${expectedMessage}`;
    if (redacted || typed) {
      return {
        type: "error", readyState: event.readyState,
        kind: `upgrade-status:${expected.status}`,
      };
    }
  }
  return {
    type: "error", readyState: event.readyState,
    raw: { message, error: errorMessage, name: error?.name ?? null },
  };
};

const attempt = (fn) => {
  try {
    return { ok: true, value: fn() };
  } catch (error) {
    return { ok: false, ...errorInfo(error) };
  }
};

const withTimeout = (promise, ms = 1000) =>
  Promise.race([promise, new Promise((resolve) => setTimeout(() => resolve("timeout"), ms))]);

const closeRecord = (name, socket, log) => new Promise((resolve) => {
  socket.addEventListener("close", (event) => {
    const row = [name, socket.readyState, event.code, event.reason, event.wasClean];
    log.push(row);
    resolve(row);
  }, { once: true });
});

const describeMessage = (data) => typeof data === "string"
  ? { kind: "text", text: data }
  : {
    kind: "binary",
    bytes: [...new Uint8Array(data)],
    text: new TextDecoder().decode(data),
  };

export default {
  async fetch(request, env) {
    const path = new URL(request.url).pathname;
    if (path === "/pair") {
      const out = {};
      const pair = new WebSocketPair();
      const seenClient = [];
      const seenServer = [];
      pair[0].accept();
      pair[1].accept();
      pair[0].addEventListener("message", (event) => seenClient.push(describe(pair[0], event.data)));
      pair[1].addEventListener("message", (event) => seenServer.push(describe(pair[1], event.data)));
      pair[0].send("from-client");
      pair[0].send(new Uint8Array([1, 2, 250]).buffer);
      pair[1].send("from-server");
      pair[1].send(new Uint8Array([3, 4]).buffer);
      await settle();
      out.client = seenClient;
      out.server = seenServer;
      out.clientBinaryType = pair[0].binaryType;
      out.serverBinaryType = pair[1].binaryType;
      const switched = new WebSocketPair();
      const switchedSeen = [];
      switched[0].accept();
      switched[1].accept();
      switched[0].binaryType = "arraybuffer";
      switched[0].addEventListener("message", (event) => switchedSeen.push(describe(switched[0], event.data)));
      switched[1].send(new Uint8Array([5]).buffer);
      await settle();
      out.switched = { binaryType: switched[0].binaryType, seen: switchedSeen };
      return Response.json(out);
    }
    if (path === "/send-blob") {
      // #390: WebSocket.send(Blob) sends the Blob's bytes as a binary frame,
      // ordered with the string, view and Blob sends around it.
      const pair = new WebSocketPair();
      const [client, server] = Object.values(pair);
      client.binaryType = "arraybuffer";
      client.accept();
      server.accept();
      const received = [];
      const done = new Promise((resolve) => {
        client.addEventListener("message", (event) => {
          received.push(describeMessage(event.data));
          if (received.length === 8) resolve();
        });
      });
      server.send("first");
      server.send(new Blob(["second"]));
      server.send(new TextEncoder().encode("third"));
      server.send(new Blob(["fourth"]));
      server.send("fifth");
      server.send(new Blob([]));
      server.send(new File(["file"], "a.txt", { type: "text/plain" }));
      server.send(new Blob(["abcdef"]).slice(2, 4));
      await done;
      return Response.json({ received });
    }
    if (path === "/send-blob-peer") {
      // The same union over a real outbound socket to a helper peer: the
      // peer echoes each frame with its opcode, so a Blob mangled into text
      // shows up as a text frame and "[object Blob]".
      const url = env.HELPER.replace(/^http:/, "ws:") + "/ws-echo";
      const ws = new WebSocket(url);
      ws.binaryType = "arraybuffer";
      const received = [];
      const result = await new Promise((resolve) => {
        ws.addEventListener("open", () => {
          ws.send("first");
          ws.send(new Blob(["second"]));
          ws.send(new TextEncoder().encode("third"));
          ws.send(new Blob(["fourth"]));
          ws.send("fifth");
        });
        ws.addEventListener("message", (event) => {
          received.push(describeMessage(event.data));
          if (received.length === 5) resolve({ ok: true });
        });
        ws.addEventListener("error", (event) => {
          resolve({
            ok: false,
            error: String(event.error?.message ?? event.message ?? "error"),
          });
        });
        ws.addEventListener("close", (event) => {
          if (received.length < 5) {
            resolve({
              ok: false,
              close: { code: event.code, reason: event.reason, wasClean: event.wasClean },
            });
          }
        });
      });
      if (ws.readyState === 1) {
        const closed = new Promise((resolve) =>
          ws.addEventListener("close", () => resolve()));
        ws.close();
        await closed;
      }
      return Response.json({ result, received });
    }
    if (path === "/send-connecting") {
      // #396: send() on a CONNECTING outbound socket throws workerd's
      // default TypeError (the accept() refusal), not InvalidStateError.
      const attempt = (socket) => {
        try {
          socket.send("text");
          return { ok: true };
        } catch (error) {
          return { ok: false, ...errorInfo(error) };
        }
      };
      const attemptCall = (fn) => {
        try {
          return { ok: true, value: fn() };
        } catch (error) {
          return { ok: false, ...errorInfo(error) };
        }
      };
      const ws = new WebSocket("ws://127.0.0.1:1/");
      const before = ws.readyState;
      const sent = attempt(ws);
      const after = {
        readyState: ws.readyState,
        bufferedAmount: ws.bufferedAmount,
      };
      ws.close();

      // close() while CONNECTING puts workerd's adapter in its Released
      // state: readyState reads OPEN, send() drops and counts discarded
      // bytes, until the cancelled handshake settles.
      const closing = new WebSocket("ws://127.0.0.1:1/");
      let sawError = false;
      const settled = new Promise((resolve) => {
        closing.addEventListener("error", () => {
          sawError = true;
          resolve();
        });
        closing.addEventListener("open", () => resolve());
      });
      const closingBefore = closing.readyState;
      closing.close();
      const closeDuringConnecting = {
        before: closingBefore,
        afterClose: closing.readyState,
        secondClose: attemptCall(() => {
          closing.close(1001, "x");
          return closing.readyState;
        }),
        sendText: attempt(closing),
        bufferedAfterText: closing.bufferedAmount,
        sendBlob: (() => {
          try {
            closing.send(new Blob(["yz"]));
            return { ok: true };
          } catch (error) {
            return { ok: false, ...errorInfo(error) };
          }
        })(),
        bufferedAfterBlob: closing.bufferedAmount,
      };
      await settled;
      closeDuringConnecting.sawError = sawError;
      closeDuringConnecting.finalReadyState = closing.readyState;

      // accept() on a dialed socket refuses while CONNECTING and after
      // close() puts it in Released, including after it settles closed.
      const accepting = new WebSocket("ws://127.0.0.1:1/");
      const acceptWhileConnecting = attemptCall(() => accepting.accept());
      const acceptingSettled = new Promise((resolve) => {
        accepting.addEventListener("error", () => {});
        accepting.addEventListener("close", resolve);
        setTimeout(resolve, 1500);
      });
      accepting.close(1001, "x");
      const acceptAfterClose = attemptCall(() => accepting.accept());
      const acceptingCloseState = accepting.readyState;
      await acceptingSettled;
      const acceptAfterSettled = attemptCall(() => accepting.accept());

      // A failed dial fires error then close with workerd's fixed reason.
      const failed = new WebSocket("ws://127.0.0.1:1/");
      let failedError = false;
      let failedErrorEvent = null;
      const failedClose = new Promise((resolve) => {
        failed.addEventListener("error", (event) => {
          failedError = true;
          failedErrorEvent = describeDialError(event, "network-lost");
        });
        failed.addEventListener("close", (event) => resolve({
          code: event.code, reason: event.reason, wasClean: event.wasClean,
        }));
        setTimeout(() => resolve({ timeout: true }), 1500);
      });
      const failedCloseEvent = await failedClose;
      const acceptAfterFailure = attemptCall(() => failed.accept());

      // A non-101 dial reports the status through a TypeError.
      const wsBase = env.HELPER.replace(/^http:/, "ws:");
      const declined = new WebSocket(`${wsBase}/ws-decline`);
      let declinedError = false;
      let declinedErrorEvent = null;
      const declinedClose = new Promise((resolve) => {
        declined.addEventListener("error", (event) => {
          declinedError = true;
          declinedErrorEvent = describeDialError(event, { status: 404 });
        });
        declined.addEventListener("close", (event) => resolve({
          code: event.code, reason: event.reason, wasClean: event.wasClean,
        }));
        setTimeout(() => resolve({ timeout: true }), 1500);
      });
      const declinedCloseEvent = await declinedClose;

      const pair = new WebSocketPair();
      const invalidCloseCodes = {};
      for (const code of [999, 999.9, NaN, Infinity, "abc", 1004, 1005, 1006, 1015, 5000]) {
        invalidCloseCodes[String(code)] = attemptCall(() => pair[0].close(code));
      }
      const invalidReasons = {
        ascii124: attemptCall(() => pair[0].close(1000, "x".repeat(124))),
        utf8_124: attemptCall(() => pair[0].close(1000, "\u00e9".repeat(62))),
      };
      return Response.json({
        before,
        sent,
        after,
        closeDuringConnecting,
        acceptWhileConnecting,
        acceptAfterClose,
        acceptingCloseState,
        acceptAfterSettled,
        acceptingFinalState: accepting.readyState,
        failedError,
        failedErrorEvent,
        failedCloseEvent,
        acceptAfterFailure,
        failedFinalState: failed.readyState,
        declinedError,
        declinedErrorEvent,
        declinedCloseEvent,
        declinedFinalState: declined.readyState,
        invalidCloseCodes,
        invalidReasons,
        pairClient: attempt(pair[0]),
        pairServer: attempt(pair[1]),
      });
    }
    if (path === "/upgrade-close-state") {
      const opened = await fetch(`${env.HELPER}/ws-echo`, {
        headers: { Upgrade: "websocket" },
      });
      const ws = opened.webSocket;
      const unaccepted = {
        readyState: ws.readyState,
        close: attempt(() => {
          ws.close(1000, "early");
          return ws.readyState;
        }),
        send: attempt(() => ws.send("early")),
      };
      ws.accept();
      const log = [];
      const closed = closeRecord("upgrade", ws, log);
      const accepted = ws.readyState;
      ws.close(1000, "bye");
      const afterClose = ws.readyState;
      const sendWhileClosing = attempt(() => ws.send("x"));
      const secondClose = attempt(() => {
        ws.close(1001, "second");
        return ws.readyState;
      });
      await withTimeout(closed);
      return Response.json({
        unaccepted,
        accepted,
        afterClose,
        sendWhileClosing,
        secondClose,
        log,
        final: ws.readyState,
      });
    }
    if (path === "/pair-close-state") {
      const state = (ws) => ws.readyState;
      const out = {};

      // Both ends accepted: the server closes and the client auto-replies.
      {
        const pair = new WebSocketPair();
        const [client, server] = Object.values(pair);
        client.accept();
        server.accept();
        const log = [];
        let insideClose = null;
        client.addEventListener("close", () => {
          insideClose = {
            readyState: state(client),
            secondClose: attempt(() => client.close(1000, "manual")),
          };
        });
        const clientClosed = closeRecord("client", client, log);
        const serverClosed = closeRecord("server", server, log);
        const before = [state(client), state(server)];
        server.close(1000, "bye");
        const afterClose = [state(client), state(server)];
        const sendWhileClosing = attempt(() => server.send("x"));
        const secondClose = attempt(() => {
          server.close(1001, "second");
          return state(server);
        });
        const afterSecond = [state(client), state(server)];
        await withTimeout(Promise.all([clientClosed, serverClosed]));
        out.echo = {
          before,
          afterClose,
          sendWhileClosing,
          secondClose,
          afterSecond,
          insideClose,
          log,
          final: [state(client), state(server)],
        };
      }

      // Peer end not accepted: it never reads the close, so the sender stays
      // CLOSING until the peer is accepted and completes the handshake.
      {
        const pair = new WebSocketPair();
        const [client, server] = Object.values(pair);
        server.accept();
        const log = [];
        const clientClosed = closeRecord("client", client, log);
        const serverClosed = closeRecord("server", server, log);
        const before = [state(client), state(server)];
        server.close(1000, "solo");
        const afterClose = [state(client), state(server)];
        const sendWhileClosing = attempt(() => server.send("x"));
        const secondClose = attempt(() => {
          server.close(1001, "second");
          return state(server);
        });
        await new Promise((resolve) => setTimeout(resolve, 20));
        const whileUnaccepted = [state(client), state(server)];
        client.accept();
        await withTimeout(Promise.all([clientClosed, serverClosed]));
        out.unacceptedPeer = {
          before,
          afterClose,
          sendWhileClosing,
          secondClose,
          whileUnaccepted,
          log,
          final: [state(client), state(server)],
        };
      }

      // Closing the client end is symmetric.
      {
        const pair = new WebSocketPair();
        const [client, server] = Object.values(pair);
        client.accept();
        server.accept();
        const log = [];
        const clientClosed = closeRecord("client", client, log);
        const serverClosed = closeRecord("server", server, log);
        client.close(1002, "from-client");
        const afterClose = [state(client), state(server)];
        await withTimeout(Promise.all([clientClosed, serverClosed]));
        out.clientClose = {
          afterClose,
          log,
          final: [state(client), state(server)],
        };
      }

      // allowHalfOpen: the peer receives the close but does not auto-reply, so
      // its close event sees CLOSING until it calls close().
      {
        const pair = new WebSocketPair();
        const [client, server] = Object.values(pair);
        client.accept({ allowHalfOpen: true });
        server.accept();
        const log = [];
        const clientClosed = closeRecord("client", client, log);
        const serverClosed = closeRecord("server", server, log);
        server.close(1000, "half");
        await withTimeout(clientClosed);
        const afterClientClosed = [state(client), state(server)];
        const manual = attempt(() => {
          client.close(1000, "reply");
          return state(client);
        });
        await withTimeout(serverClosed);
        out.halfOpen = {
          afterClientClosed,
          manual,
          log,
          final: [state(client), state(server)],
        };
      }

      return Response.json(out);
    }
    if (path === "/pair-close-unaccepted") {
      // #400: close() on a pair socket neither accept() nor
      // state.acceptWebSocket() claimed is refused with workerd's
      // accept-refusal TypeError after argument conversion and validation,
      // instead of closing locally. Code and reason validation (including a
      // reason without a code) precedes the accept check, and a refused close
      // leaves readyState OPEN.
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
      const pair = new WebSocketPair();
      const socket = pair[0];
      const results = {
        noArgs: attemptClose(socket),
        withReason: attemptClose(socket, 1000, "bye"),
        fractionalValid: attemptClose(socket, 1000.5),
        fractionalInvalid: attemptClose(socket, 999.9),
        fractionalReason: attemptClose(socket, 1000.5, "bye"),
        nan: attemptClose(socket, NaN),
        infinity: attemptClose(socket, Infinity),
        longReason: attemptClose(socket, 1000, "x".repeat(124)),
        missingCodeReason: attemptClose(socket, undefined, "bye"),
        missingCodeEmptyReason: attemptClose(socket, undefined, ""),
        missingCodeNoReason: attemptClose(socket, undefined),
        missingCodeLongReason: attemptClose(socket, undefined, "x".repeat(124)),
        invalidCodeLongReason: attemptClose(socket, 999, "x".repeat(124)),
        afterRefusals: socket.readyState,
      };
      // A refused close must not have consumed the socket: accept() and a
      // later close still work normally.
      socket.accept();
      pair[1].accept();
      results.acceptedState = socket.readyState;
      return Response.json(results);
    }
    if (path === "/ws-handoff-close") {
      // #400 review: the pair client end handed off in a 101 response is
      // Released in workerd. After the handoff its close() returns silently
      // with readyState OPEN, after the normal argument validation.
      const pair = new WebSocketPair();
      const [client, server] = Object.values(pair);
      server.accept();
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
      let messages = 0;
      server.addEventListener("message", () => {
        messages += 1;
        if (messages === 1) {
          const result = {
            before: client.readyState,
            close: attemptClose(client, 1000.5, "bye"),
            afterClose: client.readyState,
            closeNoArgs: attemptClose(client),
            closeInvalid: attemptClose(client, 999.9),
            closeMissingCodeReason: attemptClose(client, undefined, "bye"),
            afterRefusals: client.readyState,
            send: attemptSend(client, "x"),
          };
          server.send(JSON.stringify(result));
        } else {
          server.send("ok");
        }
      });
      return new Response(null, { status: 101, webSocket: client });
    }
    if (path !== "/ws") return new Response("not found", { status: 404 });
    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);
    server.accept();
    let binaries = 0;
    server.addEventListener("message", (event) => {
      const data = event.data;
      let view = null;
      try { view = [...new Uint8Array(data)]; } catch (error) { view = `throw ${error.name}`; }
      server.send(JSON.stringify({
        binaryType: server.binaryType,
        typeofData: typeof data,
        tag: Object.prototype.toString.call(data),
        instanceOfArrayBuffer: data instanceof ArrayBuffer,
        byteLength: data?.byteLength ?? data?.size ?? null,
        view,
        text: typeof data === "string" ? data : null,
      }));
      if (typeof data !== "string" && binaries++ === 0) server.binaryType = "arraybuffer";
    });
    return new Response(null, { status: 101, webSocket: client });
  },
};
