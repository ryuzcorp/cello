// Modified by Ryuz Corp (Cello): facet reset/abort regression fixture (cellDST v0.7.0 #17). Apache-2.0.
import { DurableObject } from 'cloudflare:workers';

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

export class Child extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    // One identity per run, so a caller can tell the run it reached.
    this.born = `${Date.now()}:${Math.random()}`;
  }

  // Keeps a write transaction open most of the time, so the facet's database
  // is locked against any other run of it, and commits `churn` every so
  // often, so a later caller can see whether this run is still writing. The
  // marker line is the only signal that reaches the caller while the first
  // transaction is open, since the reply waits on that transaction's write.
  churn() {
    const born = this.born;
    this.ctx.waitUntil(
      (async () => {
        for (let round = 1; round < 1000; round++) {
          try {
            await this.ctx.storage.transaction(async () => {
              this.ctx.storage.kv.put('churn', `${born}:${round}`);
              if (round === 1) console.log(`facet-reset held ${born}`);
              await sleep(1500);
            });
          } catch {}
          await sleep(50);
        }
      })(),
    );
    return born;
  }

  churned() {
    return this.ctx.storage.kv.get('churn') ?? null;
  }

  async write(value) {
    await this.ctx.storage.transaction(async () => {
      this.ctx.storage.kv.put('value', value);
    });
    return `${this.born}|${this.ctx.storage.kv.get('value')}`;
  }
}

export class Parent extends DurableObject {
  facet() {
    return this.ctx.facets.get('child', () => ({ class: this.ctx.exports.Child }));
  }

  async fetch(request) {
    const url = new URL(request.url);
    try {
      switch (url.pathname) {
        case '/churn':
          return new Response(await this.facet().churn());
        case '/churned':
          return new Response(String(await this.facet().churned()));
        case '/write':
          return new Response(await this.facet().write(url.searchParams.get('a')));
        case '/throw':
          // A throwing critical section resets the parent and its facets.
          await this.ctx.blockConcurrencyWhile(async () => {
            throw new Error('the block failed');
          });
          return new Response('unreachable');
        case '/stale':
          // The same reset from a reaction the event no longer owns: by the
          // time the block fails, `ctx` is not the executing cell.
          this.ctx.waitUntil(
            (async () => {
              await sleep(50);
              try {
                await this.ctx.blockConcurrencyWhile(async () => {
                  throw new Error('the stale block failed');
                });
              } catch {}
            })(),
          );
          return new Response('scheduled');
        case '/abort':
          this.ctx.abort(new Error('the parent stopped'));
          return new Response('unreachable');
      }
    } catch (error) {
      return new Response(`error: ${error.message}`, { status: 500 });
    }
    return new Response('not found', { status: 404 });
  }
}

export default {
  fetch(request, env) {
    if (new URL(request.url).pathname === '/health') return new Response('ok');
    return env.PARENT.getByName('only').fetch(request);
  },
};
