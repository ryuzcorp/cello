// The reporter's repro from upstream denoland/celld#256, syntax fixed and
// scaled down: the handler sleeps 4 s under a 0.5 s operation deadline
// (`CELLO_OPERATION_DEADLINE_MS=500` in the test). Each copy beats a
// timestamp into its own storage key every 200 ms while it runs, so the test
// can tell whether two copies ever overlapped. A `hang` mode parks on a
// never-settling promise instead, pinning the handler budget as the only
// bound on a stuck alarm.

import { DurableObject } from "cloudflare:workers";

const SLEEP_MS = 4000;
const BEAT_MS = 200;

export class Cell extends DurableObject {
  async alarm() {
    const mode = (await this.ctx.storage.get("mode")) ?? "slow";
    if (mode === "fail") {
      const n = ((await this.ctx.storage.get("fails")) ?? 0) + 1;
      await this.ctx.storage.put("fails", n);
      throw new Error(`fail ${n}`);
    }
    if (mode === "hang") {
      const t0 = (await this.ctx.storage.get("t0")) ?? Date.now();
      const id = `${Date.now()}-${Math.floor(Math.random() * 1e9)}`;
      await this.ctx.storage.put(`copy-${id}`, { start: Date.now() - t0, end: null });
      await this.ctx.storage.put(`beats-${id}`, [Date.now() - t0]);
      // Never settles: only the handler budget ends this copy.
      await new Promise(() => {});
      return;
    }
    const t0 = (await this.ctx.storage.get("t0")) ?? Date.now();
    const id = `${Date.now()}-${Math.floor(Math.random() * 1e9)}`;
    await this.ctx.storage.put(`copy-${id}`, { start: Date.now() - t0, end: null });
    const beat = async () => {
      const key = `beats-${id}`;
      const beats = (await this.ctx.storage.get(key)) ?? [];
      beats.push(Date.now() - t0);
      await this.ctx.storage.put(key, beats);
    };
    await beat();
    const timer = setInterval(() => {
      beat().catch(() => {});
    }, BEAT_MS);
    try {
      await new Promise((resolve) => setTimeout(resolve, SLEEP_MS));
    } finally {
      clearInterval(timer);
    }
    const prev = (await this.ctx.storage.get(`copy-${id}`)) ?? {};
    await this.ctx.storage.put(`copy-${id}`, { start: prev.start ?? null, end: Date.now() - t0 });
  }

  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/arm-slow") {
      await this.ctx.storage.put("mode", "slow");
      await this.ctx.storage.put("t0", Date.now());
      for (const prefix of ["copy-", "beats-"]) {
        for (const [key] of await this.ctx.storage.list({ prefix })) {
          await this.ctx.storage.delete(key);
        }
      }
      await this.ctx.storage.setAlarm(Date.now() + 10);
      return new Response("armed\n");
    }
    if (url.pathname === "/log-slow") {
      const copies = [];
      for (const [key, value] of await this.ctx.storage.list({ prefix: "copy-" })) {
        const id = key.slice("copy-".length);
        copies.push({
          id,
          start: value.start,
          end: value.end,
          beats: (await this.ctx.storage.get(`beats-${id}`)) ?? [],
        });
      }
      return Response.json({ copies });
    }
    if (url.pathname === "/arm-fail") {
      await this.ctx.storage.put("mode", "fail");
      await this.ctx.storage.put("fails", 0);
      await this.ctx.storage.setAlarm(Date.now() + 10);
      return new Response("armed\n");
    }
    if (url.pathname === "/log-fail") {
      return Response.json({ fails: (await this.ctx.storage.get("fails")) ?? 0 });
    }
    if (url.pathname === "/arm-hang") {
      await this.ctx.storage.put("mode", "hang");
      await this.ctx.storage.put("t0", Date.now());
      for (const prefix of ["copy-", "beats-"]) {
        for (const [key] of await this.ctx.storage.list({ prefix })) {
          await this.ctx.storage.delete(key);
        }
      }
      await this.ctx.storage.setAlarm(Date.now() + 10);
      return new Response("armed\n");
    }
    if (url.pathname === "/log-hang") {
      const copies = [];
      for (const [key, value] of await this.ctx.storage.list({ prefix: "copy-" })) {
        const id = key.slice("copy-".length);
        copies.push({
          id,
          start: value.start,
          end: value.end,
          beats: (await this.ctx.storage.get(`beats-${id}`)) ?? [],
        });
      }
      return Response.json({ copies });
    }
    return new Response("not found", { status: 404 });
  }
}

export default {
  fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/arm-fail" || url.pathname === "/log-fail") {
      return env.CELL.get(env.CELL.idFromName("fail")).fetch(request);
    }
    if (url.pathname === "/arm-hang" || url.pathname === "/log-hang") {
      return env.CELL.get(env.CELL.idFromName("hang")).fetch(request);
    }
    return env.CELL.get(env.CELL.idFromName("slow")).fetch(request);
  },
};
