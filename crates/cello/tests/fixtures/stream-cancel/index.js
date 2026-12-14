// Cancel semantics of a default ReadableStream (#371). Every check runs inside
// the isolate and the route reports only what it observed, so the test asserts
// behavior rather than the fixture's conclusions.
//
// WHATWG Streams ReadableStreamCancel: a stream that is already closed
// resolves without running the underlying source's cancel() again, and an
// errored stream rejects with its stored error (again without running the
// source). Workerd follows the spec, so cancelling a closed or cancelled
// body a second time is a no-op that never re-enters application code.

const json = (body, status = 200) => Response.json(body, { status });

const errorInfo = (error) => ({
  name: error?.name ?? String(error),
  message: error?.message ?? String(error),
});

/// Both settlements, tagged, so a check never awaits a promise that may hang.
const settle = (promise) =>
  Promise.resolve(promise).then(
    (value) => ({ status: "ok", value }),
    (error) => ({ status: "error", error: errorInfo(error) }),
  );

const checks = (failures) => {
  const check = (name, ok, detail) => {
    if (!ok) failures.push(`${name}: ${detail}`);
  };
  return check;
};

/// A stream that ends by itself: a later cancel resolves on both calls and
/// never runs the source's cancel().
async function cancelAfterClose(check) {
  let cancels = 0;
  const rs = new ReadableStream({
    start(controller) {
      controller.enqueue("only");
      controller.close();
    },
    cancel() {
      cancels += 1;
      return "source-value";
    },
  });
  const reader = rs.getReader();
  const first = await reader.read();
  const end = await reader.read();
  reader.releaseLock();
  const closedBefore = rs.cancel("after-close");
  const second = await settle(rs.cancel("again"));
  const firstResult = await settle(closedBefore);
  check("closed: chunks still read", first.value === "only" && end.done === true, `${first.value} ${end.done}`);
  check("closed: first cancel resolves undefined", firstResult.status === "ok" && firstResult.value === undefined, JSON.stringify(firstResult));
  check("closed: second cancel resolves undefined", second.status === "ok" && second.value === undefined, JSON.stringify(second));
  check("closed: the source cancel never runs", cancels === 0, `cancels=${cancels}`);
  const reReader = rs.getReader();
  check("closed: still closed for a new reader", (await reReader.read()).done === true, "a read after the cancel yielded a chunk");
  reReader.releaseLock();
}

/// A live stream cancelled twice while the source's own cancel promise is
/// still parked: the second cancel resolves right away and the source runs
/// exactly once. The source's return value is not the cancel() result. Both
/// source calls share one parked promise, so this observes the divergence
/// without depending on a promise the runtime may never settle.
async function cancelTwice(check) {
  let cancels = 0;
  let release;
  const parked = new Promise((resolve) => (release = resolve));
  const rs = new ReadableStream({
    cancel() {
      cancels += 1;
      return parked;
    },
  });
  const first = rs.cancel("first");
  let secondSettled = "pending";
  const second = rs.cancel("second").then(
    (value) => {
      secondSettled = value === undefined ? "undefined" : JSON.stringify(value);
    },
    (error) => {
      secondSettled = `rejected:${errorInfo(error).message}`;
    },
  );
  for (let turn = 0; turn < 16; turn += 1) await null;
  check("double: second resolves before the source settles", secondSettled === "undefined", `second=${secondSettled}`);
  check("double: the source ran once", cancels === 1, `cancels=${cancels}`);
  release("source-settled");
  const firstResult = await settle(first);
  await second;
  check("double: first resolves undefined", firstResult.status === "ok" && firstResult.value === undefined, JSON.stringify(firstResult));
  check("double: still one source cancel", cancels === 1, `cancels=${cancels}`);
}

/// An errored stream rejects a cancel with its stored error, the same object,
/// and never runs the source.
async function cancelAfterError(check) {
  let cancels = 0;
  let controller;
  const rs = new ReadableStream({
    start(c) {
      controller = c;
    },
    cancel() {
      cancels += 1;
    },
  });
  const stored = new Error("boom");
  controller.error(stored);
  const first = await settle(rs.cancel("one"));
  const second = await settle(rs.cancel("two"));
  check("errored: first cancel rejects with the stored error", first.status === "error" && first.error.message === "boom", JSON.stringify(first));
  check("errored: second cancel rejects with the stored error", second.status === "error" && second.error.message === "boom", JSON.stringify(second));
  check("errored: the source cancel never runs", cancels === 0, `cancels=${cancels}`);
  const identity = await rs.cancel("three").then(() => "resolved", (error) => error);
  check("errored: the rejection value is the stored error", identity === stored, "the rejection was not the stored error");
}

/// A released reader refuses a cancel with workerd's TypeError; the stream's
/// own cancel still works and runs the source once.
async function cancelAfterRelease(check) {
  let cancels = 0;
  const rs = new ReadableStream({
    start(controller) {
      controller.enqueue("chunk");
    },
    cancel(reason) {
      cancels += 1;
      return `source:${reason}`;
    },
  });
  const reader = rs.getReader();
  await reader.read();
  reader.releaseLock();
  const released = await settle(reader.cancel("reader"));
  check(
    "released: reader.cancel rejects released",
    released.status === "error" && released.error.name === "TypeError" && released.error.message === "This ReadableStream reader has been released.",
    JSON.stringify(released),
  );
  check("released: the source cancel has not run", cancels === 0, `cancels=${cancels}`);
  const streamCancel = await settle(rs.cancel("stream"));
  check("released: stream.cancel resolves undefined", streamCancel.status === "ok" && streamCancel.value === undefined, JSON.stringify(streamCancel));
  check("released: the source ran once", cancels === 1, `cancels=${cancels}`);
  check("released: the stream is not locked", rs.locked === false, "the stream stayed locked");
}

/// A cancel marks the stream disturbed even when it was already closed or
/// errored: the cancel itself follows the state rules above, but the stream
/// has still been cancelled, so using it as a Request body throws workerd's
/// disturbed TypeError.
const DISTURBED =
  "This ReadableStream is disturbed (has already been read from), and cannot be used as a body.";

async function cancelDisturbs(check) {
  const bodyOf = (stream) => {
    try {
      new Request("http://test/", { body: stream, method: "POST" });
      return "accepted";
    } catch (error) {
      return errorInfo(error);
    }
  };
  const refused = (info) => info && info.name === "TypeError" && info.message === DISTURBED;

  const closed = new ReadableStream({ start: (c) => c.close() });
  const closedCancel = await settle(closed.cancel("closed"));
  const closedBody = bodyOf(closed);
  check("disturbed: a closed cancel resolves", closedCancel.status === "ok" && closedCancel.value === undefined, JSON.stringify(closedCancel));
  check("disturbed: a cancelled closed stream is refused as a body", refused(closedBody), JSON.stringify(closedBody));

  let controller;
  const errored = new ReadableStream({ start: (c) => (controller = c) });
  controller.error(new Error("boom"));
  const erroredCancel = await settle(errored.cancel("errored"));
  const erroredBody = bodyOf(errored);
  check("disturbed: an errored cancel rejects with the stored error", erroredCancel.status === "error" && erroredCancel.error.message === "boom", JSON.stringify(erroredCancel));
  check("disturbed: a cancelled errored stream is refused as a body", refused(erroredBody), JSON.stringify(erroredBody));

  const bytes = new ReadableStream({ type: "bytes", start: (c) => c.close() });
  const byteCancel = await settle(bytes.cancel("bytes"));
  const byteBody = bodyOf(bytes);
  check("disturbed: a byte cancel resolves", byteCancel.status === "ok" && byteCancel.value === undefined, JSON.stringify(byteCancel));
  check("disturbed: a cancelled byte stream is refused as a body", refused(byteBody), JSON.stringify(byteBody));

  const identity = new IdentityTransformStream();
  await identity.writable.getWriter().close();
  const identityCancel = await settle(identity.readable.cancel("identity"));
  const identityBody = bodyOf(identity.readable);
  check("disturbed: an identity cancel resolves", identityCancel.status === "ok" && identityCancel.value === undefined, JSON.stringify(identityCancel));
  check("disturbed: a cancelled identity transform is refused as a body", refused(identityBody), JSON.stringify(identityBody));
}

export default {
  async fetch(request) {
    const { pathname } = new URL(request.url);
    if (pathname === "/health") return new Response("ok");
    if (pathname !== "/conformance") return json({ error: "not found" }, 404);
    const failures = [];
    const check = checks(failures);
    await cancelAfterClose(check);
    await cancelTwice(check);
    await cancelAfterError(check);
    await cancelAfterRelease(check);
    await cancelDisturbs(check);
    return json({ failures });
  },
};
