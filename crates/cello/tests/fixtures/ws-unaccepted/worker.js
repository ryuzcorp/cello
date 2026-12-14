// Modified by Ryuz Corp (Cello): a cell whose dials are never accepted must
// not accumulate their held backlogs without bound (cellDST #151 follow-up).
// Apache-2.0.
import { DurableObject } from 'cloudflare:workers';

// Close codes the peer observed on the dialed sockets, by code.
const closes = {};

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const label = (ws) => ['CONNECTING', 'OPEN', 'CLOSING', 'CLOSED'][ws.readyState];

export class Cell extends DurableObject {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === '/reset') {
      // Past CELLO_TEST_BLOCK_LIMIT_MS: the object resets and its runtime,
      // with every unaccepted backlog it holds, is released.
      this.ctx.blockConcurrencyWhile(async () => {
        await sleep(600);
      });
      return new Response('blocking');
    }
    if (url.pathname === '/absorb') {
      // The reviewer's shape: frames arrive, then accept() and close() run in
      // the same turn, so the flush turn and the close both see the backlog.
      try {
        const opened = await fetch(url.origin + '/peer', {
          headers: { Upgrade: 'websocket' },
        });
        await sleep(200);
        opened.webSocket.accept();
        opened.webSocket.close();
        return new Response('absorbed');
      } catch (error) {
        return new Response(`error=${error}`);
      }
    }
    if (url.pathname === '/cross') {
      try {
        const opened = await fetch(url.origin + '/peer', {
          headers: { Upgrade: 'websocket' },
        });
        const ws = opened.webSocket;
        await sleep(300);
        ws.accept();
        return new Response(`state=${label(ws)}`);
      } catch (error) {
        return new Response(`error=${error}`);
      }
    }
    if (url.pathname !== '/dial') return new Response('ok');
    // A dial nobody accepts, awaited inside the event so the socket is the
    // cell's own: the frames the peer sends are held on it for a caller that
    // never comes.
    try {
      await fetch(url.origin + '/peer', { headers: { Upgrade: 'websocket' } });
    } catch {
      // A refused dial is the shape under test on older builds.
    }
    return new Response('ok');
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === '/peer') {
      const [client, server] = Object.values(new WebSocketPair());
      server.accept();
      // 3 MiB per dial: under the per-socket cap, above enough that the
      // cell's 64 MiB total is reached inside the host's 32-socket limit.
      server.send(new Uint8Array(1024 * 1024));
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
    if (['/dial', '/reset', '/absorb', '/cross'].includes(url.pathname)) {
      return env.CELL.get(env.CELL.idFromName('one')).fetch(request);
    }
    return new Response('ok');
  },
};
