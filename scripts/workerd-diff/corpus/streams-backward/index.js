// #387: pipe_to_backward_propagation (default on from compatibility date
// 2026-11-17) makes pipeTo()/pipeThrough() reject with the destination's
// error or cancel reason, after the source's cancel, instead of resolving.

const text = (body) => new Response(body, { headers: { "content-type": "text/plain; charset=utf-8" } });
const report = (value) => text(JSON.stringify(value));
const errorInfo = (error) => ({ name: error?.name ?? String(error), message: error?.message ?? String(error) });

const routes = {
  async "/transform-pipe-cancel-idle"() {
    let cancelled = null;
    const source = new ReadableStream({
      start: (c) => (c.enqueue("a"), c.enqueue("b")),
      cancel: (reason) => (cancelled = reason),
    });
    const ts = new TransformStream();
    const outcome = source.pipeTo(ts.writable).then(() => "done", errorInfo);
    const reader = ts.readable.getReader();
    const first = await reader.read().then(
      ({ value, done }) => ({ value: String(value), done }),
      (error) => errorInfo(error));
    const second = await reader.read().then(
      ({ value, done }) => ({ value: String(value), done }),
      (error) => errorInfo(error));
    reader.releaseLock();
    await ts.readable.cancel("bye");
    const settled = await outcome;
    return report({
      first,
      second,
      outcome: settled,
      cancelled: cancelled === null ? null : String(cancelled),
      sourceLocked: source.locked,
    });
  },

  async "/pipe-dest-error-completing"() {
    let cancelled = null;
    const source = new ReadableStream({
      start: (c) => c.enqueue("a"),
      cancel: (reason) => (cancelled = reason),
    });
    let controller;
    const dest = new WritableStream({
      start(c) { controller = c; },
      write() { controller.error(new Error("dest-broken")); },
    });
    const outcome = await source.pipeTo(dest).then(() => "done", errorInfo);
    return report({
      outcome,
      cancelled: cancelled === null ? null : errorInfo(cancelled),
      sourceLocked: source.locked,
    });
  },

  async "/pipe-dest-error-cancel-fails"() {
    let cancelled = null;
    const source = new ReadableStream({
      start: (c) => c.enqueue("a"),
      cancel: (reason) => {
        cancelled = reason;
        return Promise.reject(new Error("cancel-fail"));
      },
    });
    let controller;
    const dest = new WritableStream({
      start(c) { controller = c; },
      write() { controller.error(new Error("dest-broken")); },
    });
    const outcome = await source.pipeTo(dest).then(() => "done", errorInfo);
    return report({
      outcome,
      cancelled: cancelled === null ? null : errorInfo(cancelled),
      sourceLocked: source.locked,
    });
  },

  async "/pipe-dest-error-prevent-cancel"() {
    let cancelCalled = false;
    const source = new ReadableStream({
      start: (c) => c.enqueue("a"),
      cancel: () => (cancelCalled = true),
    });
    let controller;
    const dest = new WritableStream({
      start(c) { controller = c; },
      write() { controller.error(new Error("dest-broken")); },
    });
    const outcome = await source.pipeTo(dest, { preventCancel: true })
      .then(() => "done", errorInfo);
    return report({ outcome, cancelCalled, sourceLocked: source.locked });
  },

  async "/pipe-dest-closing-idle"() {
    const log = [];
    let release;
    let closeStartedResolve;
    const closeStarted = new Promise((resolve) => (closeStartedResolve = resolve));
    const dest = new WritableStream({
      close() {
        closeStartedResolve();
        return new Promise((resolve) => (release = resolve));
      },
    });
    const writer = dest.getWriter();
    const closeP = writer.close();
    writer.releaseLock();
    const source = new ReadableStream({
      cancel: (reason) => log.push("cancel:" + errorInfo(reason).message),
    });
    const pipe = source.pipeTo(dest).then(() => "done", errorInfo);
    await closeStarted;
    await new Promise((resolve) => setTimeout(resolve, 0));
    release();
    await closeP.catch(() => {});
    const outcome = await pipe;
    return report({ outcome, log, sourceLocked: source.locked });
  },

  async "/pipe-dest-closing-write"() {
    const log = [];
    let release;
    let closeStartedResolve;
    const closeStarted = new Promise((resolve) => (closeStartedResolve = resolve));
    const dest = new WritableStream({
      close() {
        log.push("sink-close");
        closeStartedResolve();
        return new Promise((resolve) => (release = resolve));
      },
    });
    const writer = dest.getWriter();
    const closeP = writer.close();
    writer.releaseLock();
    const source = new ReadableStream({
      start: (c) => c.enqueue("a"),
      cancel: (reason) => log.push("cancel:" + errorInfo(reason).message),
    });
    const pipe = source.pipeTo(dest).then(() => "done", errorInfo);
    await closeStarted;
    await new Promise((resolve) => setTimeout(resolve, 0));
    release();
    await closeP.catch(() => {});
    const outcome = await pipe;
    return report({ outcome, log, sourceLocked: source.locked });
  },
};

export default {
  async fetch(request) {
    const handler = routes[new URL(request.url).pathname];
    if (!handler) return new Response("not found", { status: 404 });
    return handler(request);
  },
};
