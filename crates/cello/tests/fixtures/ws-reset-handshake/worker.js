// Modified by Ryuz Corp (Cello): an outbound handshake that finishes after
// its Durable Object was reset must not attach to the replacement runtime
// (#370). Apache-2.0.
import { DurableObject } from 'cloudflare:workers';

// A facet hosted in a dynamically loaded Worker: its code and its cell scope
// live in the loaded Worker's isolate, while the root cell that opened it
// runs here. Its own dial is the "late handshake after a root reset" leg.
const FACET_SOURCE = `
import { DurableObject } from "cloudflare:workers";
export class Child extends DurableObject {
  async fetch(request) {
    const url = new URL(request.url);
    const delay = url.searchParams.get("delay") ?? "2000";
    // Not awaited: the handshake outlives the event that started it.
    this.ctx.waitUntil(fetch(url.origin + "/slow-peer?delay=" + delay, {
      headers: { Upgrade: "websocket" },
    }).catch(() => {}));
    return new Response("dialing\\n");
  }
}`;

// What the peer's server end observed when the dialed socket ended. The
// peer runs in this Worker's isolate, like the dials in ws-unaccepted.
let last = null;
// The same record for the control dial of a runtime that is still alive.
let controlLast = null;

export class Cell extends DurableObject {
  // The facet class comes from a Worker Loader, so the facet runs in that
  // loaded Worker's isolate and only its own cell record is open there.
  facet() {
    const worker = this.env.LOADER.get('ws-reset-facet', () => ({
      compatibilityDate: '2026-01-01',
      mainModule: 'm.js',
      modules: { 'm.js': FACET_SOURCE },
      env: {},
    }));
    return this.ctx.facets.get('child', () => ({
      class: worker.getDurableObjectClass('Child'),
    }));
  }

  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === '/start') {
      const delay = url.searchParams.get('delay') ?? '2000';
      // Not awaited: the event answers at once and the handshake outlives
      // it, so the response can land after a reset and reactivation.
      this.ctx.waitUntil(
        fetch(`${url.origin}/slow-peer?delay=${delay}`, {
          headers: { Upgrade: 'websocket' },
        }).catch(() => {}),
      );
      return new Response('started\n');
    }
    if (url.pathname === '/facet-start') {
      const delay = url.searchParams.get('delay') ?? '2000';
      // The facet makes the dial; the root only starts it, then resets.
      this.ctx.waitUntil(
        this.facet()
          .fetch(new Request(`${url.origin}/facet-dial?delay=${delay}`))
          .catch(() => {}),
      );
      return new Response('started\n');
    }
    if (url.pathname === '/dial-now') {
      // Control: the dialing runtime is alive across the handshake, so the
      // socket opens and can be closed from the cell like any other.
      const opened = await fetch(`${url.origin}/peer`, {
        headers: { Upgrade: 'websocket' },
      });
      const ws = opened.webSocket;
      ws.accept();
      ws.close(1000, 'control');
      return Response.json({ upgraded: Boolean(ws), protocol: opened.headers.get('sec-websocket-protocol') });
    }
    if (url.pathname === '/reset') {
      // Past `CELLO_TEST_BLOCK_LIMIT_MS`: the limit breaks this event and the
      // object is reset, so the instance and every wait it holds are gone
      // (do-block-limit, #261/#267).
      const outcome = await this.ctx
        .blockConcurrencyWhile(async () => {
          await new Promise(() => {});
        })
        .then(
          () => 'settled',
          (error) => `reset:${error?.message ?? error}`,
        );
      return new Response(`${outcome}\n`);
    }
    // `/ping` reaches the replacement runtime before the handshake finishes:
    // the cell is reactivated at the same epoch.
    return new Response('pong\n');
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === '/health') return new Response('ok');
    if (url.pathname === '/slow-peer') {
      const delay = Number(url.searchParams.get('delay') ?? '0');
      // Answering the upgrade late is what puts the handshake after the
      // dialing runtime: the dial waits here while the object resets.
      if (delay > 0) await new Promise((resolve) => setTimeout(resolve, delay));
      const [client, server] = Object.values(new WebSocketPair());
      server.accept();
      server.addEventListener('close', (event) => {
        last = {
          code: event.code,
          reason: event.reason,
          clean: event.wasClean,
        };
      });
      return new Response(null, { status: 101, webSocket: client });
    }
    if (url.pathname === '/peer') {
      const [client, server] = Object.values(new WebSocketPair());
      server.accept();
      server.addEventListener('close', (event) => {
        controlLast = { code: event.code, reason: event.reason, clean: event.wasClean };
      });
      return new Response(null, { status: 101, webSocket: client });
    }
    if (url.pathname === '/last') return Response.json({ last, controlLast });
    return env.CELL.get(env.CELL.idFromName('one')).fetch(request);
  },
};
