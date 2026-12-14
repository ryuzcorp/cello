// Modified by Ryuz Corp (Cello): a cell whose dials are never accepted must
// not accumulate their held backlogs without bound (cellDST #151 follow-up).
// Apache-2.0.
import { DurableObject } from 'cloudflare:workers';

// Close codes the peer observed on the dialed sockets, by code.
const closes = {};
// Close codes the /cross dial's own peer observed.
const crossCloses = {};

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const label = (ws) => ['CONNECTING', 'OPEN', 'CLOSING', 'CLOSED'][ws.readyState];

export class Cell extends DurableObject {
  async fetch(request) {
    const url = new URL(request.url);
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
    if (url.pathname === '/quiet') {
      // A dial that greets with nothing and only closes: no bytes to bound,
      // so only the retained-close count can.
      try {
        await fetch(url.origin + '/peer?quiet=1', {
          headers: { Upgrade: 'websocket' },
        });
      } catch {}
      return new Response('ok');
    }
    if (url.pathname === '/unaccepted') {
      return new Response(String(__celloUnacceptedCountForTestOnly()));
    }
    if (url.pathname === '/cross') {
      try {
        const opened = await fetch(url.origin + '/peer?tag=cross', {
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
      const tag = url.searchParams.get('tag');
      server.onclose = (event) => {
        const seen = tag === 'cross' ? crossCloses : closes;
        seen[event.code] = (seen[event.code] ?? 0) + 1;
      };
      if (url.searchParams.get('quiet') === '1') {
        server.close(1000, 'quiet');
        return new Response(null, { status: 101, webSocket: client });
      }
      if (url.searchParams.get('close') === '1') {
        setTimeout(() => server.close(1000, 'done'), 50);
      }
      return new Response(null, { status: 101, webSocket: client });
    }
    if (url.pathname === '/codes') {
      return new Response(JSON.stringify({ closes, cross: crossCloses }));
    }
    if (['/dial', '/absorb', '/cross', '/quiet', '/unaccepted'].includes(url.pathname)) {
      return env.CELL.get(env.CELL.idFromName('one')).fetch(request);
    }
    return new Response('ok');
  },
};
