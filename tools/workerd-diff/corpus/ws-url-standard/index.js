// WebSocket URL parsing, mapping, protocol validation and the protocol /
// extensions values after open, under websocket_standard_url_and_extensions
// (#394). The same worker runs under websocket_legacy_url_and_extensions so
// each flag side is pinned against workerd.
const report = (value) => new Response(JSON.stringify(value), {
  headers: { "content-type": "text/plain; charset=utf-8" },
});

const errorInfo = (error) => ({
  ctor: error?.constructor?.name ?? typeof error,
  name: error?.name ?? String(error),
  message: String(error?.message ?? error),
  isDom: error instanceof DOMException,
});

const constructAndClose = (url, protocols) => {
  try {
    const ws = protocols === undefined
      ? new WebSocket(url)
      : new WebSocket(url, protocols);
    const value = ws.url;
    try { ws.close(); } catch {}
    return { ok: true, url: value };
  } catch (error) {
    return { ok: false, ...errorInfo(error) };
  }
};

const openConnection = async (url) => {
  let ws;
  try {
    ws = new WebSocket(url);
  } catch (error) {
    return { constructorError: errorInfo(error) };
  }
  const before = {
    url: ws.url,
    protocol: ws.protocol,
    extensions: ws.extensions,
    readyState: ws.readyState,
  };
  let after = null;
  const result = await new Promise((resolve) => {
    ws.addEventListener("open", () => {
      after = {
        protocol: ws.protocol,
        extensions: ws.extensions,
        readyState: ws.readyState,
      };
      ws.send("url");
    });
    ws.addEventListener("message", (event) => {
      resolve({ message: JSON.parse(event.data) });
    });
    ws.addEventListener("error", (event) => {
      resolve({ error: String(event.error?.message ?? event.message ?? "error") });
    });
    ws.addEventListener("close", (event) => {
      resolve({ close: { code: event.code, reason: event.reason, wasClean: event.wasClean } });
    });
  });
  // Close cleanly after a successful exchange so the helper peer's handshake
  // completes on both runtimes before the request ends.
  if (ws.readyState === 1) {
    const closed = new Promise((resolve) =>
      ws.addEventListener("close", () => resolve()));
    ws.close();
    await closed;
  }
  return { before, after, ...result };
};

export default {
  async fetch(request, env) {
    const { pathname } = new URL(request.url);
    if (pathname !== "/urls") return new Response("not found", { status: 404 });
    const wsBase = env.HELPER.replace(/^http:/, "ws:");
    const urls = {
      http: "http://127.0.0.1:1/",
      httpsUserinfo: "https://user:pass@127.0.0.1:1/b?c",
      normalized: "ws://127.0.0.1:1/a/../b",
      bareWss: "wss://127.0.0.1:1",
      fragment: "ws://127.0.0.1:1/#frag",
      emptyFragment: "ws://127.0.0.1:1/#",
      ftp: "ftp://127.0.0.1:1/",
      empty: "",
      relative: "test",
      absolutePath: "/path",
      queryOnly: "?",
      colonNoSlashes: "ws:127.0.0.1:1/",
      idnHost: "ws://h\u00e9.test:1/",
      surroundedWhitespace: "  ws://127.0.0.1:1/ ",
      dataUrl: "data:,x",
      fileUrl: "file:///x",
      noHost: "ws://",
      tabPath: "ws://127.0.0.1:1/\t",
      spacePath: "ws://127.0.0.1:1/a b",
    };
    const urlResults = {};
    for (const [name, url] of Object.entries(urls)) {
      urlResults[name] = constructAndClose(url);
    }
    urlResults.urlObject = constructAndClose(new URL("ws://127.0.0.1:1/x"));
    urlResults.numeric = constructAndClose(123);
    return report({
      urlResults,
      httpOpen: await openConnection(`${env.HELPER}/ws-url`),
      wsOpen: await openConnection(`${wsBase}/ws-url`),
      repeatedProtocolsDifferentCase: constructAndClose(
        "ws://127.0.0.1:1/", ["echo", "Echo"]),
      repeatedProtocolsSameCase: constructAndClose(
        "ws://127.0.0.1:1/", ["echo", "echo"]),
      invalidProtocolToken: constructAndClose(
        "ws://127.0.0.1:1/", "invalid protocol with spaces"),
      invalidProtocolTokenInList: constructAndClose(
        "ws://127.0.0.1:1/", ["ok", "invalid protocol"]),
    });
  },
};
