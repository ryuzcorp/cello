// Modified by Ryuz Corp (Cello): overlapping-transaction regression fixture (upstream denoland/celld#325 / cello #321). Apache-2.0.
import { DurableObject } from 'cloudflare:workers';

export class Cell extends DurableObject {
  tx(label, log) {
    const started = Date.now();
    return this.ctx.storage
      .transaction(async (t) => {
        log.push(`${label} callback ran`);
        await t.get(label);
        await t.put(label, `${label}-committed`);
      })
      .then(
        () => log.push(`${label} ok ${Date.now() - started}ms`),
        (e) => log.push(`${label} rejected ${Date.now() - started}ms: ${e.message}`),
      );
  }

  async fetch(request) {
    const mode = new URL(request.url).searchParams.get('mode');
    const log = [];
    const t0 = Date.now();
    if (mode === 'overlap-then-third') {
      const a = this.tx('a', log);
      const b = this.tx('b', log);
      await a;
      const c = this.tx('c', log);
      await Promise.all([b, c]);
    } else if (mode === 'background-settle') {
      const job = (async () => {
        await this.tx('stage', log);
        await this.tx('settle', log);
      })();
      this.ctx.waitUntil(job);
      await this.tx('claim-next', log);
      await this.tx('rearm', log);
      await job;
    } else if (mode === 'shared-counter' || mode === 'sibling-rollback') {
      // Overlapping increments inside one critical section: each transaction
      // must read the write of the one ahead of it, and a rolled-back
      // sibling must not take its neighbours' writes with it.
      await this.ctx.blockConcurrencyWhile(async () => {
        const increment = (label) =>
          this.ctx.storage
            .transaction(async (t) => {
              const n = (await t.get('n')) ?? 0;
              log.push(`${label} read ${n}`);
              await t.put('n', n + 1);
              await t.put(label, 1);
              if (mode === 'sibling-rollback' && label === 'b') {
                throw new Error('rollback b');
              }
            })
            .then(
              () => log.push(`${label} ok`),
              () => log.push(`${label} rolled back`),
            );
        const a = increment('a');
        const b = increment('b');
        await a;
        const c = increment('c');
        await Promise.all([b, c]);
      });
    } else if (mode === 'nested') {
      // An unawaited nested transaction inside a callback runs after the
      // outer transaction commits, the way workerd's nested
      // blockConcurrencyWhile is scheduled on the next turn (#380).
      await this.ctx.storage.transaction(async (t) => {
        await t.put('n', 1);
        await this.ctx.storage.transaction(async (inner) => {
          await inner.put('n', (await inner.get('n')) + 2);
        });
        await this.ctx.storage
          .transaction(async (inner) => {
            await inner.put('n', 99);
            throw new Error('inner rollback');
          })
          .catch(() => {});
        this.ctx.storage.transactionSync(() => {
          this.ctx.storage.kv.put('n', this.ctx.storage.kv.get('n') + 8);
        });
        this.ctx.storage.transaction(async (inner) => {
          await new Promise((resolve) => setTimeout(resolve, 20));
          await inner.put('n', (await inner.get('n')) + 4);
        });
      });
    } else if (mode === 'after-callback') {
      // A descendant that resumes after its inner callback ended, and
      // reaches the root storage handle, starts a fresh transaction.
      const later = async () => {
        let resume, child;
        const ready = new Promise((resolve) => {
          resume = resolve;
        });
        await this.ctx.storage.transaction(async (t) => {
          await t.put('n', ((await t.get('n')) ?? 0) + 1);
          child = ready.then(() =>
            this.ctx.storage.transaction(async (inner) => {
              await inner.put('n', (await inner.get('n')) + 2);
            }),
          );
          this.ctx.waitUntil(child);
        });
        resume();
        await child;
      };
      await later();
      await this.ctx.storage.transaction(later);
    } else {
      throw new Error(`unknown mode ${mode}`);
    }
    const stored = Object.fromEntries(await this.ctx.storage.list());
    const n = await this.ctx.storage.get('n');
    return Response.json({ mode, ms: Date.now() - t0, log, stored, n });
  }
}

// Overlapping transactions in a constructor's critical section: the object is
// not ready until both settle, and the second leg reads the first's write.
export class InitCell extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.ready = false;
    ctx.blockConcurrencyWhile(() => {
      ctx.storage.transaction(async (t) => {
        await t.put('init-a', 1);
      });
      ctx.storage.transaction(async (t) => {
        await new Promise((resolve) => setTimeout(resolve, 100));
        await t.put('init-b', 1);
      });
    }).then(() => {
      this.ready = true;
    });
  }

  async fetch() {
    const keys = [...(await this.ctx.storage.list()).keys()].sort();
    return Response.json({ keys, ready: Number(this.ready) });
  }
}

export default {
  fetch: (request, env) => {
    const url = new URL(request.url);
    if (url.pathname === '/health') return new Response('ok');
    // Each mode runs on its own object so the legs cannot share state.
    const mode = url.searchParams.get('mode') ?? 'probe';
    if (mode === 'constructor') {
      return env.INIT.get(env.INIT.idFromName(mode)).fetch(request);
    }
    return env.CELL.get(env.CELL.idFromName(mode)).fetch(request);
  },
};
