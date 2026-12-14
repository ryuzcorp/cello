// Modified by Ryuz Corp (Cello): outbound stream-body fixture, ported from
// cellDST's denoland/celld#324 regression (meln1k/cellDST d49d71f). Apache-2.0.

const UPSTREAM = 'http://127.0.0.1:__UPSTREAM_PORT__';
const encoder = new TextEncoder();

// The loaded worker's three uploads must each be refused before dispatch and
// each cancel its producer. The second producer's cancel never settles: the
// refusal must not wait on arbitrary producer cleanup. The third producer
// stalls in pull(), so its refusal resumes the pump's parked read as done —
// that path must not unlock the body either. A cancelled body stays locked,
// as workerd leaves it, so a later getReader() is a TypeError.
const REFUSED = `
const STALLED = 2;
export default {
  async fetch() {
    let cancelled = 0;
    const errors = [];
    const bodies = [];
    for (let i = 0; i < 3; i++) {
      const body = new ReadableStream({
        pull(c) {
          if (i === STALLED) return new Promise(() => {});
          c.enqueue(new Uint8Array(65536));
        },
        cancel() {
          cancelled++;
          if (i === 1) return new Promise(() => {});
        }
      });
      bodies.push(body);
      try { await fetch('https://blocked.invalid/', {method: 'POST', body}); }
      catch (e) { errors.push(String(e)); }
    }
    await new Promise(resolve => setTimeout(resolve, 20));
    return Response.json({
      cancelled,
      errors,
      locked: bodies.map((body) => body.locked === true),
      stalledLocked: bodies[STALLED].locked === true,
      regrab: bodies.map((body) => {
        try { body.getReader(); return "unlocked"; }
        catch (e) { return e instanceof TypeError ? "locked" : String(e); }
      }),
    });
  }
};`;

// Yield each part in turn: a Uint8Array as it is, a stream chunk by chunk.
function concat(parts) {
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
}

export default {
  async fetch(request, env) {
    const mode = new URL(request.url).searchParams.get('mode');
    if (new URL(request.url).pathname === '/health') return new Response('ok');
    if (mode === 'response') {
      return new Response(new ReadableStream({
        start(c) { c.enqueue(encoder.encode('streamed response')); c.close(); },
      }));
    }
    if (mode === 'aborted') {
      let cancelled = false;
      const controller = new AbortController();
      const reason = new Error('stop upload');
      const body = new ReadableStream({
        pull() { return new Promise(() => {}); },
        cancel() { cancelled = true; },
      });
      const pending = fetch(`${UPSTREAM}/sink`, {
        method: 'POST', body, signal: controller.signal,
      });
      await new Promise((resolve) => setTimeout(resolve, 20));
      controller.abort(reason);
      try { await pending; }
      catch (error) { return Response.json({ cancelled, reasonPreserved: error === reason }); }
      throw new Error('the upload did not abort');
    }
    if (mode === 'denied' || mode === 'limited') {
      const worker = env.LOADER.get(mode, () => ({
        compatibilityDate: '2026-01-01',
        mainModule: 'refused.js',
        modules: { 'refused.js': REFUSED },
        ...(mode === 'denied' ? { globalOutbound: null } : {}),
      }));
      const entrypoint = mode === 'denied'
        ? worker.getEntrypoint()
        : worker.getEntrypoint(undefined, { limits: { subRequests: 0 } });
      return entrypoint.fetch(request);
    }
    try {
      const source = await fetch(`${UPSTREAM}/source`);
      const size = Number(source.headers.get('content-length'));
      let body = source.body;
      let length = size;
      if (mode === 'multipart') {
        const head = encoder.encode(
          '--b\r\nContent-Disposition: form-data; name="file"; filename="f"\r\n\r\n');
        const tail = encoder.encode('\r\n--b--\r\n');
        length = head.byteLength + size + tail.byteLength;
        const fixed = new FixedLengthStream(length);
        concat([head, source.body, tail]).pipeTo(fixed.writable);
        body = fixed.readable;
      }
      const sink = await fetch(`${UPSTREAM}/sink`, { method: 'POST', body });
      return Response.json({ length, sink: await sink.json() });
    } catch (error) {
      return Response.json({ error: String(error) }, { status: 500 });
    }
  },
};
