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
    } else {
      throw new Error(`unknown mode ${mode}`);
    }
    const stored = Object.fromEntries(await this.ctx.storage.list());
    return Response.json({ mode, ms: Date.now() - t0, log, stored });
  }
}

export default {
  fetch: (request, env) => {
    const url = new URL(request.url);
    if (url.pathname === '/health') return new Response('ok');
    // Each mode runs on its own object so the two legs cannot share state.
    const cell = url.searchParams.get('mode') ?? 'probe';
    return env.CELL.get(env.CELL.idFromName(cell)).fetch(request);
  },
};
