// Modified by Ryuz Corp (Cello): early WebSocket events before accept(), in a
// cell upgrade and in a background Facet (port of meln1k/cellDST#151).
// Apache-2.0.
import { DurableObject } from 'cloudflare:workers';

// Close codes the peer observed on the dialed sockets, by code.
const closes = {};

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const label = (ws) => ['CONNECTING', 'OPEN', 'CLOSING', 'CLOSED'][ws.readyState];

// Collect the socket a caller accepted late, in wire order, ending with the
// close code.
function drain(ws, sendEcho) {
  const messages = [];
  let echoed = false;
  ws.binaryType = 'arraybuffer';
  return new Promise((resolve) => {
    ws.onmessage = ({ data }) => {
      const item = typeof data === 'string' ? data : new Uint8Array(data)[0];
      messages.push(item);
      if (sendEcho && !echoed) {
        echoed = true;
        ws.send('echo');
      }
      if (sendEcho && data === 'echo') ws.close();
    };
    ws.onclose = (event) => resolve([...messages, event.code].join(','));
    setTimeout(() => resolve([...messages, 'no-close', label(ws)].join(',')), 3000);
  });
}

export class Child extends DurableObject {
  startGreeting(url, mode) {
    // The second RPC releases work owned by the first, already ended RPC.
    const start = new Promise((resolve) => { this.resumeGreeting = resolve; });
    this.greeting = start.then(() => this.greet(url, mode));
    this.ctx.waitUntil(this.greeting);
  }
  resumeDial() { this.resumeGreeting(); }
  readGreeting() { return this.greeting; }
  async greet(url, mode) {
    if (mode === 'dial') {
      const ws = new WebSocket(url.replace('http:', 'ws:'));
      return drain(ws, true).then((result) => `open,${result}`);
    }
    const opened = await fetch(url, { headers: { Upgrade: 'websocket' } });
    const ws = opened.webSocket;
    // The peer greeted and hung up before this continuity accepted.
    await sleep(250);
    ws.accept();
    ws.accept();
    await Promise.resolve();
    return drain(ws, false);
  }
}

export class Parent extends DurableObject {
  facet() {
    return this.ctx.facets.get('child', () => ({ class: this.ctx.exports.Child }));
  }
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === '/greet') {
      const mode = url.searchParams.get('mode');
      const child = this.facet();
      const peer = mode === 'dial' ? 'dial' : 'late';
      await child.startGreeting(url.origin + '/peer?mode=' + peer, mode);
      await child.resumeDial();
      return new Response(await Promise.race([
        child.readGreeting(),
        sleep(5000).then(() => 'timeout'),
      ]));
    }
    // The cell-owned path: the object itself holds the upgrade socket.
    const mode = url.searchParams.get('mode');
    const opened = await fetch(url.origin + '/peer?mode=' + mode, {
      headers: { Upgrade: 'websocket' },
    });
    const ws = opened.webSocket;
    if (mode === 'state') {
      // Nobody accepts. workerd keeps the socket OPEN and holds the close.
      await sleep(400);
      return new Response(`state=${label(ws)}`);
    }
    // Greet (and for overflow, flood) before this continuity accepts. The
    // flood's two paced sends and the refused frame all land inside this
    // window.
    if (mode === 'overflow') {
      await sleep(1200);
      ws.accept();
      await Promise.resolve();
      // The socket's own bound refused the frame behind the cap, but what it
      // already admitted still arrives, ahead of the 1009.
      return drain(ws, false);
    }
    if (mode === 'late') await sleep(250);
    ws.accept();
    ws.accept();
    await Promise.resolve();
    return new Response(await Promise.race([
      drain(ws, mode === 'echo'),
      sleep(5000).then(() => 'timeout'),
    ]));
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === '/peer') {
      const [client, server] = Object.values(new WebSocketPair());
      server.accept();
      const mode = url.searchParams.get('mode');
      server.send(new Uint8Array([42]));
      server.send('ready');
      if (mode === 'overflow') {
        // Two legal 20 MiB messages, paced so the host's read-ahead staging
        // drains between them: the held backlog passes the 32 MiB
        // per-message cap, and the frame behind it is refused. A single
        // message is never refused, whatever it carries.
        server.send(new Uint8Array(20 * 1024 * 1024));
        setTimeout(() => {
          server.send(new Uint8Array(20 * 1024 * 1024));
          setTimeout(() => server.send('x'), 400);
        }, 400);
      } else if (mode === 'echo' || mode === 'dial') {
        server.onmessage = (event) => server.send(event.data);
      } else if (mode !== 'overflow') {
        server.close(1000, 'done');
      }
      if (mode === 'overflow') {
        server.onclose = (event) => {
          closes[event.code] = (closes[event.code] ?? 0) + 1;
        };
      }
      return new Response(null, { status: 101, webSocket: client });
    }
    if (url.pathname === '/codes') return new Response(JSON.stringify(closes));
    if (['/greet', '/cell'].includes(url.pathname)) {
      return env.PARENT.get(env.PARENT.idFromName('p')).fetch(request);
    }
    return new Response('ok');
  },
};
