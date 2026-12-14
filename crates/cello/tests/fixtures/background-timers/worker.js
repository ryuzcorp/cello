// Background work of a Durable Object (or a facet) keeps its timers, RPCs,
// fetches and input gate after the event that started it ends or another
// event resumes it (upstream denoland/celld#309; ported from cellDST).
import { DurableObject } from "cloudflare:workers";

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const abortableSleep = (ms, signal) => new Promise((resolve) => {
  if (signal.aborted) return resolve();
  const t = setTimeout(done, ms);
  signal.addEventListener("abort", done, { once: true });
  function done() { clearTimeout(t); signal.removeEventListener("abort", done); resolve(); }
});

// The issue's worker: a loop no request awaits, cut short by another
// request's abort, or work waiting on a lock another request releases.
export class Cell extends DurableObject {
  state = "idle";
  async finish() {
    this.state = "resumed";
    await sleep(10);
    this.state = "done";
  }
  async fetch(req) {
    const u = new URL(req.url);
    if (u.pathname === "/start") {
      const c = new AbortController();
      this.c = c;
      this.state = "running";
      (async () => {
        while (!c.signal.aborted) await abortableSleep(200, c.signal);
        await this.finish();
      })();
      return new Response("started");
    }
    if (u.pathname === "/abort") { this.c.abort(); return new Response("resumed"); }
    if (u.pathname === "/wait") {
      const lock = new Promise((r) => { this.unlock = r; });
      this.state = "waiting";
      lock.then(() => this.finish());
      return new Response("started");
    }
    if (u.pathname === "/unlock") { this.unlock(); return new Response("resumed"); }
    if (u.pathname === "/status") return new Response(this.state);
    return new Response("not found", { status: 404 });
  }
}

export class Other extends DurableObject {
  ping(value) { return "pong " + value; }
  // A WebSocket that echoes, as a tool server does.
  fetch() {
    const [client, server] = Object.values(new WebSocketPair());
    server.accept();
    server.addEventListener("message", (event) => server.send(event.data));
    return new Response(null, { status: 101, webSocket: client });
  }
}

// `start` begins work without waitUntil() and returns; the work waits until a
// later call to `kick` releases it, then does one kind of I/O.
export class Obj extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.results = {};
    this.releases = {};
    this.committed = "none";
  }
  start(kind, origin) {
    const released = new Promise((resolve) => { this.releases[kind] = resolve; });
    this.results[kind] = "waiting";
    (async () => {
      await released;
      this.results[kind] = "resumed";
      try {
        if (kind === "rpc") {
          this.results[kind] = "ok " + await this.env.OTHER.getByName("other").ping(1);
        } else if (kind === "timer") {
          await sleep(10);
          this.results[kind] = "ok timer";
        } else if (kind === "fetch") {
          this.results[kind] = "ok " + await (await fetch(origin + "/plain")).text();
        }
      } catch (error) {
        this.results[kind] = "error " + error.message;
      }
    })();
    return "started";
  }
  kick(kind) {
    this.releases[kind]();
    return "kicked";
  }
  result(kind) { return this.results[kind] ?? "none"; }

  // Background work whose event has ended, resumed by a later event of the
  // same live instance: it commits in a transaction. With `origin`, the
  // transaction also fetches, then awaits a timer the arming event created
  // before the transaction -- it belongs to that event, whose driver must
  // keep running while the later event's turn drives the transaction.
  armTransaction(origin) {
    const resumed = new Promise((resolve) => { this.resume = resolve; });
    let startTimer;
    const timer = origin && new Promise((resolve) => { startTimer = resolve; })
      .then(() => sleep(10));
    this.committed = "waiting";
    const work = (async () => {
      await resumed;
      try {
        await this.ctx.storage.transaction(async () => {
          await this.ctx.storage.put("result", 1);
          if (origin) {
            await (await fetch(origin + "/plain")).text();
            startTimer();
            await Promise.race([
              timer,
              sleep(2000).then(() => { throw new Error("timer starved"); }),
            ]);
          }
        });
        this.committed = "committed";
      } catch (error) {
        this.committed = "failed: " + error.message;
      }
    })();
    this.work = work;
    return "armed";
  }
  // The same work, kept by the event that arms it, as an agent keeps its
  // generation: the event is idle once it answers.
  armPlain(_kind, _origin) { return this.armTransaction(); }
  armTransactionWithUrl(_kind, origin) { return this.armTransaction(origin); }
  armKeptTransaction(_kind, origin) {
    this.armTransaction(origin);
    this.ctx.waitUntil(this.work);
    return "armed";
  }
  // The same, armed by an event that also opens a WebSocket that keeps its
  // context after the event has ended.
  async armTransactionWithSocket() {
    const response = await this.env.OTHER.getByName("tools").fetch("http://tools/", {
      headers: { Upgrade: "websocket" },
    });
    response.webSocket.accept();
    this.socket = response.webSocket;
    return this.armTransaction();
  }
  resumeTransaction() { this.resume(); return "resumed"; }
  // Resumes the work while this event holds the gate.
  async resumeInsideBlock() {
    await this.ctx.blockConcurrencyWhile(async () => {
      this.resume();
      await sleep(100);
    });
    return "resumed";
  }
  committedState() { return this.committed; }
}

export class Child extends Obj {}

export class Parent extends DurableObject {
  call(method, kind, origin) {
    const child = this.ctx.facets.get("child", () => ({ class: this.ctx.exports.Child }));
    return child[method](kind, origin);
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/health") return new Response("ok");
    const cell = url.searchParams.get("cell");
    if (cell !== null) return env.CELL.get(env.CELL.idFromName(cell)).fetch(request);
    const [, where, method, kind] = url.pathname.split("/");
    if (where === "plain") return new Response("plain");
    const answer = where === "facet"
      ? env.PARENT.getByName("parent").call(method, kind, url.origin)
      : env.OBJ.getByName("object")[method](kind, url.origin);
    return new Response(await answer);
  },
};
