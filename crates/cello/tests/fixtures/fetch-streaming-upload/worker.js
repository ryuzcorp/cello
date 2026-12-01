// Outbound streaming-upload fixture: the origin address is baked in at copy
// time (`__ORIGIN_PORT__`). Every route uploads a 32 MiB source to a sink
// that waits 2 s before reading, and reports the sink's observation, so the
// test asserts streaming from the transcript instead of wall time: a runtime
// that streams shows bytes arriving before the source finished, a buffering
// one the reverse.
const ORIGIN = "http://127.0.0.1:__ORIGIN_PORT__";
const SIZE = 32 * 1024 * 1024;
const PAUSE = 2000;

const json = (value, status = 200) => Response.json(value, { status });

const concat = (parts) => {
  let index = 0;
  let reader = null;
  return new ReadableStream({
    async pull(controller) {
      while (index < parts.length) {
        const part = parts[index];
        if (part instanceof Uint8Array) {
          index++;
          controller.enqueue(part);
          return;
        }
        reader ??= part.getReader();
        const { done, value } = await reader.read();
        if (!done) return controller.enqueue(value);
        reader = null;
        index++;
      }
      controller.close();
    },
  });
};

const routes = {
  // The boot probe hits the worker: answer 200 so the node counts as up.
  "/health": async () => new Response("ok"),
  // A fetch Response body uploads as the next fetch's body, with the length
  // its response advertised: the sink must see all 32 MiB, framed with that
  // Content-Length, and the first byte must arrive before the source ends.
  "/upload/passthrough": async () => {
    const source = await fetch(`${ORIGIN}/source?bytes=${SIZE}`);
    const sink = await fetch(`${ORIGIN}/sink?pause=${PAUSE}`, {
      method: "POST",
      headers: { "content-type": "application/octet-stream" },
      body: source.body,
    });
    return json(await sink.json());
  },
  // The buffered control: the source is drained into memory before the send
  // starts, so the source is long done when the sink reads its first byte.
  "/upload/buffered": async () => {
    const source = await fetch(`${ORIGIN}/source?bytes=${SIZE}`);
    const body = new Uint8Array(await source.arrayBuffer());
    const sink = await fetch(`${ORIGIN}/sink?pause=${PAUSE}`, {
      method: "POST",
      headers: { "content-type": "application/octet-stream" },
      body,
    });
    return json(await sink.json());
  },
  // A JavaScript stream with multipart framing uploads through a
  // FixedLengthStream, with that length on the wire.
  "/upload/multipart": async () => {
    const encoder = new TextEncoder();
    const boundary = "----probeBoundary";
    const head = encoder.encode(
        `--${boundary}\r\nContent-Disposition: form-data; name="upload"; filename="source.bin"\r\nContent-Type: video/quicktime\r\n\r\n`,
    );
    const tail = encoder.encode(`\r\n--${boundary}--\r\n`);
    const fixed = new FixedLengthStream(head.byteLength + SIZE + tail.byteLength);
    const source = await fetch(`${ORIGIN}/source?bytes=${SIZE}`);
    const piping = concat([head, source.body, tail]).pipeTo(fixed.writable);
    const sink = await fetch(`${ORIGIN}/sink?pause=${PAUSE}`, {
      method: "POST",
      headers: { "content-type": `multipart/form-data; boundary=${boundary}` },
      body: fixed.readable,
    });
    const seen = await sink.json();
    await piping;
    return json({ ...seen, framed: head.byteLength + SIZE + tail.byteLength });
  },
  // Aborting mid-upload rejects with the abort reason and cancels the
  // producer. The sink reads immediately here, so the upload is in flight
  // once it reports its first byte; the cancel flag is polled, so the
  // transcript never depends on cancellation timing.
  "/upload/abort": async () => {
    let producerCancelled = false;
    const controller = new AbortController();
    const infinite = new ReadableStream({
      start() {},
      pull(c) {
        c.enqueue(new Uint8Array(65536));
      },
      cancel() {
        producerCancelled = true;
      },
    });
    const upload = fetch(`${ORIGIN}/sink?pause=0`, {
      method: "POST",
      headers: { "content-type": "application/octet-stream" },
      body: infinite,
      duplex: "half",
      signal: controller.signal,
    });
    const deadline = Date.now() + 30_000;
    for (;;) {
      const state = await fetch(`${ORIGIN}/sink-state`).then((r) => r.json());
      if (state.received > 0) break;
      if (Date.now() > deadline) return json({ error: "sink never received" }, 500);
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
    controller.abort(new Error("stop-it"));
    let reason = null;
    try {
      await upload;
    } catch (error) {
      reason = { name: error?.name ?? null, message: String(error?.message ?? error) };
    }
    const cancelDeadline = Date.now() + 5000;
    while (!producerCancelled && Date.now() < cancelDeadline) {
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
    return json({ reason, producerCancelled });
  },
  // A FixedLengthStream that ends short of its advertised length: the close
  // resolves while the readable errors, and sending it rejects the fetch
  // instead of deadlocking against the sink.
  "/upload/short-fixed": async () => {
    const encoder = new TextEncoder();
    const fixed = new FixedLengthStream(100);
    const sending = fetch(`${ORIGIN}/sink?pause=0`, {
      method: "POST",
      headers: { "content-type": "application/octet-stream" },
      body: fixed.readable,
    }).then(async (r) => ({ status: r.status, ...(await r.json()) }))
      .catch((error) => ({ threw: error?.name ?? null, message: String(error?.message ?? error) }));
    const writer = fixed.writable.getWriter();
    await writer.write(encoder.encode("short"));
    let close = "closed";
    try {
      await writer.close();
    } catch (error) {
      close = { name: error?.name ?? null, message: String(error?.message ?? error) };
    }
    return json({ close, send: await sending });
  },
  // A plain stream carrying the length extension but yielding past it is
  // truncated to the advertised length on the wire.
  "/upload/expected-over": async () => {
    const stream = new ReadableStream({
      start(c) {
        c.enqueue(new TextEncoder().encode("abcde"));
        c.close();
      },
      expectedLength: 3,
    });
    const sink = await fetch(`${ORIGIN}/sink?pause=0`, {
      method: "POST",
      headers: { "content-type": "application/octet-stream" },
      body: stream,
    });
    return json(await sink.json());
  },
  // A source whose Content-Length lies short fails the fetch instead of
  // delivering a truncated body.
  "/upload/lie-short": async () => {
    try {
      const response = await fetch(`${ORIGIN}/lying-source?declared=100&bytes=50`);
      return json({ status: response.status, byteLength: (await response.arrayBuffer()).byteLength });
    } catch (error) {
      return json({ threw: error?.name ?? null, message: String(error?.message ?? error) });
    }
  },
  // A source whose Content-Length lies long resolves with exactly the
  // declared bytes.
  "/upload/lie-long": async () => {
    try {
      const response = await fetch(`${ORIGIN}/lying-source?declared=50&bytes=100`);
      return json({ status: response.status, byteLength: (await response.arrayBuffer()).byteLength });
    } catch (error) {
      return json({ threw: error?.name ?? null, message: String(error?.message ?? error) });
    }
  },
  // A fetched Response body uploads into a Durable Object stub, adopted
  // instead of failing the ownership check, with the length its response
  // advertised.
  "/do/passthrough": async (env) => {
    const source = await fetch(`${ORIGIN}/source?bytes=${SIZE}`);
    const stub = env.OBSERVER.get(env.OBSERVER.idFromName("do-conformance"));
    const seen = await stub.fetch(`https://do.test/observe?state=${ORIGIN}/upload-state`, {
      method: "POST",
      headers: { "content-type": "application/octet-stream" },
      body: source.body,
    });
    return json(await seen.json());
  },
  // A plain JavaScript stream uploads into a stub chunked, without
  // buffering: the object starts before the source finishes.
  "/do/jsstream": async (env) => {
    const source = await fetch(`${ORIGIN}/source?bytes=${SIZE}`);
    const reader = source.body.getReader();
    const pumped = new ReadableStream({
      async pull(c) {
        const { done, value } = await reader.read();
        if (done) c.close();
        else c.enqueue(value);
      },
    });
    const stub = env.OBSERVER.get(env.OBSERVER.idFromName("do-conformance"));
    const seen = await stub.fetch(`https://do.test/observe?state=${ORIGIN}/upload-state`, {
      method: "POST",
      headers: { "content-type": "application/octet-stream" },
      body: pumped,
      duplex: "half",
    });
    return json(await seen.json());
  },
  // Aborting a stub upload mid-body rejects with the abort reason and
  // cancels the producer.
  "/do/abort": async (env) => {
    let producerCancelled = false;
    const controller = new AbortController();
    const infinite = new ReadableStream({
      start() {},
      pull(c) { c.enqueue(new Uint8Array(65536)); },
      cancel() { producerCancelled = true; },
    });
    const stub = env.OBSERVER.get(env.OBSERVER.idFromName("do-conformance-abort"));
    const upload = stub.fetch("https://do.test/observe", {
      method: "POST",
      body: infinite,
      duplex: "half",
      signal: controller.signal,
    });
    const deadline = Date.now() + 30_000;
    for (;;) {
      const seen = await stub.fetch("https://do.test/observe-state").then((r) => r.json());
      if (seen.received > 0) break;
      if (Date.now() > deadline) return json({ error: "object never received" }, 500);
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
    controller.abort(new Error("stop-it"));
    let reason = null;
    try {
      await upload;
    } catch (error) {
      reason = { name: error?.name ?? null, message: String(error?.message ?? error) };
    }
    const cancelDeadline = Date.now() + 5000;
    while (!producerCancelled && Date.now() < cancelDeadline) {
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
    return json({ reason, producerCancelled });
  },
};

// Observes a stub upload the way the raw-TCP sink does for plain fetches:
// what framing arrived, how many bytes, and whether the source response
// was already done when the object's own read delivered its first byte.
export class Observer {
  #seen = { received: 0, ended: false, readError: null };
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/observe-state") return Response.json(this.#seen);
    if (url.pathname !== "/observe") return new Response("", { status: 204 });
    const seen = {
      received: 0,
      ended: false,
      readError: null,
      sourceDoneAtFirstByte: null,
      contentLength: null,
      transferEncoding: null,
    };
    this.#seen = seen;
    const headers = {};
    for (const [name, value] of request.headers) headers[name.toLowerCase()] = value;
    seen.contentLength = headers["content-length"] ?? null;
    seen.transferEncoding = headers["transfer-encoding"] ?? null;
    const stateUrl = url.searchParams.get("state");
    try {
      const reader = request.body.getReader();
      for (;;) {
        const { done, value } = await reader.read();
        if (done) break;
        seen.received += value.byteLength;
        // Sample the source only once the object's own read delivers a
        // byte: handler entry alone cannot tell a streamed body from one
        // buffered before the call. Bounded so a buffering regression
        // fails the test instead of hanging it.
        if (seen.sourceDoneAtFirstByte === null && stateUrl) {
          try {
            seen.sourceDoneAtFirstByte = (
              await (await fetch(stateUrl, { signal: AbortSignal.timeout(5000) })).json()
            ).sourceDone;
          } catch {
            seen.sourceDoneAtFirstByte = "state-unreachable";
          }
        }
      }
      seen.ended = true;
    } catch (error) {
      seen.readError = error?.name ?? String(error);
    }
    return Response.json(seen);
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const route = routes[url.pathname];
    if (route === undefined) return json({ error: "not found" }, 404);
    try {
      return await route(env);
    } catch (error) {
      return json({ threw: error?.name ?? null, message: String(error?.message ?? error) }, 500);
    }
  },
};
