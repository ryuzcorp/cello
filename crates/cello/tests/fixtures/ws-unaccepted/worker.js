// Modified by Ryuz Corp (Cello): a cell whose dials are never accepted must
// not accumulate their held backlogs without bound (cellDST #151 follow-up).
// Apache-2.0.
import { DurableObject } from 'cloudflare:workers';

// Close codes the peer observed on the dialed sockets, by code.
const closes = {};

export class Cell extends DurableObject {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname !== '/dial') return new Response('ok');
    const close = url.searchParams.get('close');
    // A dial nobody accepts: the frames the peer sends are held on the
    // socket for a caller that never comes.
    this.ctx.waitUntil((async () => {
      try {
        await fetch(url.origin + '/peer' + (close ? '?close=1' : ''), {
          headers: { Upgrade: 'websocket' },
        });
      } catch {
        // A refused dial is the shape under test on older builds.
      }
    })());
    return new Response('ok');
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === '/peer') {
      const [client, server] = Object.values(new WebSocketPair());
      server.accept();
      server.send(new Uint8Array(1024 * 1024));
      server.send(new Uint8Array(1024 * 1024));
      server.onclose = (event) => {
        closes[event.code] = (closes[event.code] ?? 0) + 1;
      };
      if (url.searchParams.get('close') === '1') {
        setTimeout(() => server.close(1000, 'done'), 50);
      }
      return new Response(null, { status: 101, webSocket: client });
    }
    if (url.pathname === '/codes') return new Response(JSON.stringify(closes));
    if (url.pathname === '/dial') {
      return env.CELL.get(env.CELL.idFromName('one')).fetch(request);
    }
    return new Response('ok');
  },
};
