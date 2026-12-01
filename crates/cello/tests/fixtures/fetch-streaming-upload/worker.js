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
        `Content-Type: video/quicktime\r\n\r\n`,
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
};

export default {
  async fetch(request) {
    const url = new URL(request.url);
    const route = routes[url.pathname];
    if (route === undefined) return json({ error: "not found" }, 404);
    try {
      return await route();
    } catch (error) {
      return json({ threw: error?.name ?? null, message: String(error?.message ?? error) }, 500);
    }
  },
};
