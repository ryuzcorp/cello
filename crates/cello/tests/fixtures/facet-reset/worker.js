// Modified by Ryuz Corp (Cello): facet reset/abort regression fixture (cellDST v0.7.0 #17). Apache-2.0.
import { DurableObject } from 'cloudflare:workers';

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

export class Child extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    // One identity per run, so a caller can tell the run it reached.
    this.born = `${Date.now()}:${Math.random()}`;
  }

  // Opens a write transaction and keeps it open. Until the run that holds it
  // stops, its database is locked: another run of this facet cannot open it
  // for writing. The marker line is the only signal that reaches the caller
  // while the transaction is open, since the reply waits on its write.
  hold() {
    this.ctx.waitUntil(
      this.ctx.storage
        .transaction(async () => {
          this.ctx.storage.kv.put('held', this.born);
          console.log(`facet-reset held ${this.born}`);
          await sleep(600_000);
        })
        .catch(() => {}),
    );
    return this.born;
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
        case '/hold':
          return new Response(await this.facet().hold());
        case '/write':
          return new Response(await this.facet().write(url.searchParams.get('a')));
        case '/throw':
          // A throwing critical section resets the parent and its facets.
          await this.ctx.blockConcurrencyWhile(async () => {
            throw new Error('the block failed');
          });
          return new Response('unreachable');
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
