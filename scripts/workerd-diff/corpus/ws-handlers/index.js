// WebSocket onopen/onmessage/onclose/onerror are HTML event handler IDL
// attributes (#382): defaults, primitive assignment, own-key absence,
// retained non-callable objects, listener-list position across reassignment,
// and util.inspect listing.
const report = (value) => new Response(JSON.stringify(value), {
  headers: { "content-type": "text/plain; charset=utf-8" },
});

const errorInfo = (error) => ({
  ctor: error?.constructor?.name ?? typeof error,
  name: error?.name ?? String(error),
  message: String(error?.message ?? error),
});

const describeValue = (value) => {
  if (value === null) return null;
  const type = typeof value;
  if (type === "function" || type === "symbol" || type === "bigint") return type;
  if (type === "undefined") return "undefined";
  if (type === "object") return "object";
  return value;
};

const acceptedPair = () => {
  const [client, server] = Object.values(new WebSocketPair());
  client.accept();
  server.accept();
  return [client, server];
};

export default {
  async fetch(request) {
    const { pathname } = new URL(request.url);
    if (pathname !== "/handlers") return new Response("not found", { status: 404 });
    const types = ["open", "message", "close", "error"];
    const [ws] = Object.values(new WebSocketPair());

    const defaults = {};
    const descriptors = {};
    const primitive = {};
    for (const type of types) {
      const name = `on${type}`;
      const descriptor = Object.getOwnPropertyDescriptor(WebSocket.prototype, name);
      defaults[name] = {
        read: describeValue(ws[name]),
        in: name in ws,
        own: Object.hasOwn(ws, name),
      };
      descriptors[name] = descriptor === undefined ? null : {
        enumerable: descriptor.enumerable,
        configurable: descriptor.configurable,
        get: typeof descriptor.get,
        set: typeof descriptor.set,
        data: "value" in descriptor,
      };
      const rows = [];
      for (const value of [2, "string", true, Symbol("s"), 1n, null, undefined]) {
        const fn = () => {};
        ws[name] = fn;
        const assigned = ws[name] === fn;
        ws[name] = value;
        rows.push({
          value: typeof value === "symbol" ? "symbol" : typeof value === "bigint" ? "bigint" : String(value),
          assigned,
          after: describeValue(ws[name]),
          own: Object.hasOwn(ws, name),
        });
      }
      primitive[name] = rows;
    }

    // A non-callable object is retained as the attribute value and never
    // called, not even its handleEvent method.
    const [client1, server1] = acceptedPair();
    let called = false;
    const object = { handleEvent() { called = true; } };
    server1.onmessage = object;
    const retained = server1.onmessage === object;
    const gotMessage = new Promise((resolve) => {
      server1.addEventListener("message", () => resolve());
      client1.send("hi");
    });
    await gotMessage;
    const nonCallable = {
      retained,
      called,
      stillObject: server1.onmessage === object,
    };

    // Reassignment keeps the handler's listener-list position; clearing and
    // assigning again takes a fresh position at the end.
    const [client2, server2] = acceptedPair();
    const order = [];
    const positioned = new Promise((resolve) => {
      server2.addEventListener("message", () => order.push("a"));
      server2.onmessage = () => order.push("wrong");
      server2.addEventListener("message", () => {
        order.push("c");
        resolve();
      });
      server2.onmessage = (event) => order.push(`b:${event.data}`);
      client2.send("hi");
    });
    await positioned;

    const [client3, server3] = acceptedPair();
    const freshOrder = [];
    const fresh = new Promise((resolve) => {
      server3.onmessage = () => freshOrder.push("handler1");
      server3.addEventListener("message", () => freshOrder.push("listener"));
      server3.onmessage = null;
      server3.onmessage = () => freshOrder.push("handler2");
      server3.addEventListener("message", () => resolve());
      client3.send("hi");
    });
    await fresh;

    const [client4, server4] = acceptedPair();
    let closeCalls = 0;
    const closeEvent = new Promise((resolve) => {
      server4.onclose = (event) => {
        closeCalls++;
        resolve(event.code);
      };
    });
    client4.close(1000, "done");
    const closeCode = await closeEvent;

    // A listener cleared mid-dispatch must not run from the dispatch snapshot.
    const [client5, server5] = acceptedPair();
    const clearMid = [];
    await new Promise((resolve) => {
      server5.addEventListener("message", () => {
        clearMid.push("L1");
        server5.onmessage = null;
      });
      server5.onmessage = () => clearMid.push("H");
      server5.addEventListener("message", () => {
        clearMid.push("L2");
        resolve();
      });
      client5.send("hi");
    });

    // Replacing the handler mid-dispatch runs the new handler at its position.
    const [client6, server6] = acceptedPair();
    const swapMid = [];
    await new Promise((resolve) => {
      server6.addEventListener("message", () => {
        swapMid.push("L1");
        server6.onmessage = () => swapMid.push("H2");
      });
      server6.onmessage = () => swapMid.push("H1");
      server6.addEventListener("message", () => {
        swapMid.push("L2");
        resolve();
      });
      client6.send("hi");
    });

    // A listener removed mid-dispatch is skipped.
    const [client7, server7] = acceptedPair();
    const removeMid = [];
    await new Promise((resolve) => {
      const later = () => removeMid.push("later");
      server7.addEventListener("message", () => {
        removeMid.push("L1");
        server7.removeEventListener("message", later);
      });
      server7.addEventListener("message", later);
      server7.addEventListener("message", () => {
        removeMid.push("L2");
        resolve();
      });
      client7.send("hi");
    });

    // An own on<type> data property runs ahead of regular listeners.
    const [client8, server8] = acceptedPair();
    const ownProp = [];
    await new Promise((resolve) => {
      Object.defineProperty(server8, "onmessage", {
        value: () => ownProp.push("own"),
        configurable: true,
        writable: true,
      });
      server8.addEventListener("message", () => {
        ownProp.push("L");
        resolve();
      });
      client8.send("hi");
    });

    // The handler receiver is the global object, as workerd's C++ handler
    // attributes invoke their callable (not the socket).
    const [client9, server9] = acceptedPair();
    let handlerReceiver = "unset";
    await new Promise((resolve) => {
      server9.onmessage = function () {
        handlerReceiver = this === globalThis ? "global"
          : this === server9 ? "socket" : "other";
      };
      server9.addEventListener("message", () => resolve());
      client9.send("hi");
    });

    // The same event-handler machinery backs AbortSignal.onabort.
    const controller = new AbortController();
    const abortLog = [];
    controller.signal.addEventListener("abort", () => {
      abortLog.push("L1");
      controller.signal.onabort = null;
    });
    controller.signal.onabort = () => abortLog.push("H");
    controller.signal.addEventListener("abort", () => abortLog.push("L2"));
    controller.abort();
    const controller2 = new AbortController();
    let abortReceiver = "unset";
    controller2.signal.onabort = function () {
      abortReceiver = this === globalThis ? "global"
        : this === controller2.signal ? "signal" : "other";
    };
    controller2.abort();

    const { inspect } = await import("node:util");
    const inspectSocket = new WebSocketPair()[0];
    const inspectLines = inspect(inspectSocket)
      .split("\n")
      .map((line) => line.trim().replace(/,$/, ""))
      .filter((line) => /^on(open|message|close|error):/.test(line));

    return report({
      defaults,
      descriptors,
      primitive,
      nonCallable,
      handlerPosition: order,
      clearedFreshPosition: freshOrder,
      closeHandler: { code: closeCode, calls: closeCalls },
      clearMid,
      swapMid,
      removeMid,
      ownProp,
      handlerReceiver,
      abortClear: abortLog,
      abortReceiver,
      inspectLines,
    });
  },
};
