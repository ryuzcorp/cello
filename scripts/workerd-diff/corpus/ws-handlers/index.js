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
      inspectLines,
    });
  },
};
